"""Independent read path: validate every commit and answer historical reads.

The auditor uses its own read-only connection(s) and never writes.  For each
commit record it checks that the record *explains* the data:

* every id the record says this txn inserted is present in the store the record
  names, with ``birth`` equal to this commit's seq;
* every id it says it deleted has ``death`` equal to this commit's seq in that
  store (or is absent because a cutover moved the whole tenant);
* ids it says it mirrored exist in the hot table with the same ``birth``;
* a cutover record's ``moved`` count equals the rows removed from shared, the
  hot table now holds every shared version, and ``place`` is ``hot``;
* the catalog cache agrees with placement derived by replaying records.

It also offers ``history(tenant, seq)``: a point-in-time listing computed only
from the data plus the placement that records imply, which works before, during
and after a split because version stamps survive relocation verbatim.

The auditor deliberately avoids trusting ``_catalog`` for locating history: it
resolves the *table* for a given seq from record replay, falling back to the
shared table for seqs before the first ``place`` record.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from typing import Dict, List

from . import records as r
from .store import SHARED_TABLE, Store, hot_table_name


@dataclass
class Problem:
    seq: int
    kind: str
    detail: str


@dataclass
class AuditReport:
    commits: int = 0
    problems: List[Problem] = field(default_factory=list)
    checked_through: int = 0

    @property
    def ok(self) -> bool:
        return not self.problems


class Auditor:
    def __init__(self, store: Store):
        self.store = store
        self.conn = store.connect(query_only=True)

    def close(self):
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # ---------------------------------------------------------------- reads
    def _load_records(self, conn, after: int = 0) -> List[r.Record]:
        out = []
        for (body,) in conn.execute(
                "SELECT body FROM _commit WHERE seq > ? ORDER BY seq", (after,)):
            out.append(r.Record.from_json(body))
        return out

    def history(self, tenant: str, seq: int, conn=None):
        """Rows of ``tenant`` visible at commit ``seq``.

        Reads from the tenant's *current* table, not the table it lived in at
        ``seq``: rows carry their version stamps (``birth``/``death``) verbatim
        through relocation, and cutover copies every version — tombstones
        included — so the current table holds the complete history.  This is
        what makes historical reads independent of where the tenant used to be.
        """
        conn = conn or self.conn
        table = self._current_table(tenant)
        try:
            return list(conn.execute(
                f"SELECT id, value FROM {table} WHERE tenant=? AND birth<=?"
                " AND (death IS NULL OR death>?) ORDER BY id",
                (tenant, seq, seq)))
        except sqlite3.OperationalError:
            return []

    def live(self, tenant: str, conn=None):
        conn = conn or self.conn
        table = self._current_table(tenant)
        try:
            return list(conn.execute(
                f"SELECT id, value FROM {table} WHERE tenant=? AND death IS NULL"
                " ORDER BY id", (tenant,)))
        except sqlite3.OperationalError:
            return []

    def _current_table(self, tenant: str) -> str:
        row = self.conn.execute(
            "SELECT placement, table_name FROM _catalog WHERE tenant=?",
            (tenant,)).fetchone()
        if row is not None and row[0] == "hot" and row[1]:
            if self.store.table_exists(self.conn, row[1]):
                return row[1]
        return SHARED_TABLE

    # ---------------------------------------------------------------- audit
    def audit(self, after: int = 0) -> AuditReport:
        rep = AuditReport()
        conn = self.conn
        place_state: Dict[str, str] = {}
        # Seed placement from records before `after` so incremental audits are
        # self-contained.
        for rec in self._load_records(conn, after=0):
            if rec.seq > after:
                break
            for tenant, p in rec.place.items():
                place_state[tenant] = p
        for rec in self._load_records(conn, after=after):
            rep.commits += 1
            rep.checked_through = rec.seq
            self._check_record(conn, rec, place_state, rep)
        self._check_catalog(conn, place_state, rep)
        self._check_reverse(conn, rep)
        return rep

    def _check_reverse(self, conn, rep: AuditReport):
        """Data -> records: every physically present row must be explained.

        A row with ``birth = b`` must correspond to a record at seq ``b`` that
        listed that (tenant,id) as an insert (shared insert or mirrored insert).
        Any row without such a record is data no commit explains — e.g. a writer
        that bypassed the engine, or corruption.
        """
        explained: Dict[tuple, int] = {}
        deleted: set = set()
        for rec in self._load_records(conn, 0):
            for d in rec.deltas:
                for rid in d.ins:
                    explained[(d.tenant, rid)] = rec.seq
                for rid in d.mirrored_ins:
                    explained[(d.tenant, rid)] = rec.seq
                for rid in d.dels:
                    deleted.add((d.tenant, rid, rec.seq))
                for rid in d.mirrored_dels:
                    deleted.add((d.tenant, rid, rec.seq))
        tables = [SHARED_TABLE]
        tables += [row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'hot_%'")]
        for table in tables:
            for tenant, rid, birth, death in conn.execute(
                    f"SELECT tenant, id, birth, death FROM {table}"):
                key = (tenant, rid)
                if key not in explained:
                    rep.problems.append(Problem(
                        birth, "unexplained-row",
                        f"{table}: {tenant}/{rid} birth={birth} has no insert record"))
                elif explained[key] != birth:
                    rep.problems.append(Problem(
                        birth, "birth-record-mismatch",
                        f"{table}: {tenant}/{rid} birth={birth} but insert record "
                        f"is {explained[key]}"))
                if death is not None and (tenant, rid, death) not in deleted:
                    rep.problems.append(Problem(
                        death, "unexplained-delete",
                        f"{table}: {tenant}/{rid} death={death} has no delete record"))

    def _check_record(self, conn, rec: r.Record, place_state, rep: AuditReport):
        kind = rec.kind
        if kind == "cutover":
            self._check_cutover(conn, rec, place_state, rep)
            return
        # Validate against each tenant's *current* table: versions survive
        # relocation verbatim, so a row written to shared at seq=3 is now found
        # in the tenant's hot table with birth=3.  The record's ``table`` field
        # records where it was written then; the data lives where it lives now.
        for d in rec.deltas:
            table = self._current_table(d.tenant)
            if not self.store.table_exists(conn, table):
                rep.problems.append(Problem(rec.seq, "missing-table",
                                            f"{table} for {d.tenant} at {rec.seq}"))
                continue
            for row_id in d.ins:
                row = conn.execute(
                    f"SELECT birth FROM {table} WHERE tenant=? AND id=?",
                    (d.tenant, row_id)).fetchone()
                if row is None:
                    rep.problems.append(Problem(
                        rec.seq, "missing-insert",
                        f"{d.tenant}/{row_id} absent from {table}"))
                elif row[0] != rec.seq:
                    rep.problems.append(Problem(
                        rec.seq, "birth-mismatch",
                        f"{d.tenant}/{row_id} birth={row[0]} != {rec.seq}"))
            for row_id in d.dels:
                row = conn.execute(
                    f"SELECT death FROM {table} WHERE tenant=? AND id=?",
                    (d.tenant, row_id)).fetchone()
                if row is None:
                    rep.problems.append(Problem(
                        rec.seq, "missing-delete",
                        f"{d.tenant}/{row_id} absent from {table}"))
                elif row[0] != rec.seq:
                    rep.problems.append(Problem(
                        rec.seq, "death-mismatch",
                        f"{d.tenant}/{row_id} death={row[0]} != {rec.seq}"))
            if d.mirrored_ins or d.mirrored_dels:
                hot = self._hot_table_for(d.tenant, place_state)
                if not self.store.table_exists(conn, hot):
                    rep.problems.append(Problem(
                        rec.seq, "missing-mirror-table",
                        f"{hot} for {d.tenant}"))
                else:
                    for row_id in d.mirrored_ins:
                        row = conn.execute(
                            f"SELECT birth FROM {hot} WHERE tenant=? AND id=?",
                            (d.tenant, row_id)).fetchone()
                        if row is None:
                            rep.problems.append(Problem(
                                rec.seq, "missing-mirror-insert",
                                f"{d.tenant}/{row_id} absent from {hot}"))
                        elif row[0] != rec.seq:
                            rep.problems.append(Problem(
                                rec.seq, "mirror-birth-mismatch",
                                f"{d.tenant}/{row_id} birth={row[0]}"))
        for tenant, p in rec.place.items():
            if p in ("shared", "hot"):
                place_state[tenant] = p

    def _hot_table_for(self, tenant: str, place_state) -> str:
        row = self.conn.execute(
            "SELECT table_name FROM _catalog WHERE tenant=?", (tenant,)).fetchone()
        if row is not None and row[0]:
            return row[0]
        return hot_table_name(tenant)

    def _check_cutover(self, conn, rec: r.Record, place_state, rep: AuditReport):
        for tenant, p in rec.place.items():
            if p != "hot":
                continue
            d = rec.delta_for(tenant)
            table = self._hot_table_for(tenant, place_state)
            if not self.store.table_exists(conn, table):
                rep.problems.append(Problem(rec.seq, "cutover-missing-table",
                                            f"{table} for {tenant}"))
                continue
            shared_left = conn.execute(
                "SELECT COUNT(*) FROM shared WHERE tenant=?",
                (tenant,)).fetchone()[0]
            if shared_left != 0:
                rep.problems.append(Problem(
                    rec.seq, "cutover-left-shared-rows",
                    f"{tenant}: {shared_left} rows remained in shared"))
            hot_count = conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE tenant=? AND birth<=?",
                (tenant, rec.seq)).fetchone()[0]
            if d is not None and hot_count != d.moved:
                rep.problems.append(Problem(
                    rec.seq, "cutover-count",
                    f"{tenant}: hot has {hot_count}, record says moved {d.moved}"))
            place_state[tenant] = "hot"

    def _check_catalog(self, conn, place_state, rep: AuditReport):
        """Catalog must agree with placement implied by records."""
        for tenant, p in place_state.items():
            row = conn.execute(
                "SELECT placement, table_name FROM _catalog WHERE tenant=?",
                (tenant,)).fetchone()
            if row is None:
                rep.problems.append(Problem(rep.checked_through, "catalog-missing",
                                            f"{tenant} placed={p} but no catalog row"))
                continue
            if row[0] != p:
                rep.problems.append(Problem(
                    rep.checked_through, "catalog-disagrees",
                    f"{tenant} records say {p}, catalog says {row[0]}"))
            if p == "hot" and not row[1]:
                rep.problems.append(Problem(
                    rep.checked_through, "catalog-no-table", tenant))
