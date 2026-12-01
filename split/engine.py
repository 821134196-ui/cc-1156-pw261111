"""Engine: routing, multi-tenant transactions, and the split protocol.

Transaction invariants
----------------------
1. A write transaction is one SQLite transaction touching any mix of ``shared``
   and ``hot_*`` tables plus the commit log.  Its record is written inside that
   transaction, so a record exists iff the work exists, and it lists every
   tenant touched with the store used and exact ids inserted/deleted (including
   ids mirrored into a split tenant's hot table).  A transaction may therefore
   write a tenant being split and tenants staying shared, and is fully explained.

2. Rows are versioned (see :mod:`split.store`); relocation copies versions
   verbatim, so point-in-time reads are identical from either store.

3. Placement changes only in a commit whose record names it (``place``).  The
   record is authoritative; ``_catalog`` is a cache checked by
   :mod:`split.audit` against record replay.

Split protocol
--------------
``split_start`` creates the hot table, fixes watermark = MAX(id) in shared and
marks the tenant pending (``copying`` in dual mode, ``frozen`` in freeze mode).
Rows with id <= watermark are copied in batches (short commits); rows above it
are mirrored at write time in dual mode.  ``split_cutover`` is *one* commit that
reconciles hot to the full shared image, verifies equality, deletes the shared
rows, flips the catalog and records ``place``.

Crash handling
--------------
* Death between batch commits: placement is still ``shared``, shared rows are
  untouched, ``_copyprog`` holds a durable cursor; ``resume_split`` continues.
* Death inside the cutover commit: atomic — the tenant is either still shared
  with a complete hot mirror, or hot.
* A long transaction that opened before the split and commits during it is
  explained by its own record (``mirrored_ins``/``mirrored_dels``; ``store``
  reflects the placement at commit time).  A long transaction that read from the
  tenant's old store *before* cutover and then writes after cutover cannot be
  reconciled by SQLite's copy-on-write alone; :class:`StaleSnapshot` is raised
  by the audit path and callers retry (see docs).
"""

from __future__ import annotations

import sqlite3
import time
import uuid
from typing import Dict, Optional

from . import records as r
from .store import ROW_COLS, SHARED_TABLE, Store

PLACE_SHARED = "shared"
PLACE_HOT = "hot"

PENDING_NONE = "none"
PENDING_COPY = "copying"     # dual: writers keep working; writes mirrored
PENDING_FREEZE = "frozen"    # freeze: writers of this tenant are refused

MODE_DUAL = "dual"
MODE_FREEZE = "freeze"


class SplitError(Exception):
    pass


class TenantFrozen(SplitError):
    """A writer touched a tenant inside its freeze window; retry after cutover."""


class StaleSnapshot(SplitError):
    """A transaction observed a tenant's store across its relocation boundary."""


class Engine:
    def __init__(self, path: str, *, store: Optional[Store] = None):
        self.store = store or Store(path)
        self._conn: Optional[sqlite3.Connection] = None

    # ------------------------------------------------------------- plumbing
    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            self._conn = self.store.connect()
        return self._conn

    def close(self):
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def head_seq(self) -> int:
        return self.store.head_seq(self.conn)

    # ------------------------------------------------------------- routing
    def _catalog(self, tenant: str):
        return self.store.catalog_row(self.conn, tenant)

    def placement(self, tenant: str) -> str:
        row = self._catalog(tenant)
        return row[0] if row else PLACE_SHARED

    def table_of(self, tenant: str) -> str:
        row = self._catalog(tenant)
        if row and row[0] == PLACE_HOT:
            table = row[3]
            if not self.store.table_exists(self.conn, table):
                raise SplitError(f"catalog points at missing table {table!r}")
            return table
        return SHARED_TABLE

    def _route(self, conn, tenant):
        """(table, placement, pending, mode) for a write; raises TenantFrozen."""
        row = self.store.catalog_row(conn, tenant)
        if row is None:
            return SHARED_TABLE, PLACE_SHARED, PENDING_NONE, MODE_DUAL
        placement, pending, mode, table = row[0], row[1], row[2], row[3]
        if pending == PENDING_FREEZE:
            raise TenantFrozen(tenant)
        if placement == PLACE_HOT:
            return table, placement, pending, mode
        return SHARED_TABLE, placement, pending, mode

    # --------------------------------------------------------------- writes
    def begin(self) -> "Txn":
        return Txn(self)

    def begin_read(self) -> "ReadTxn":
        return ReadTxn(self)

    def _precheck_frozen(self, tenant: str) -> None:
        """Cheap pre-lock check so frozen writers fail fast instead of queueing.

        The authoritative check is repeated inside the transaction
        (:meth:`Txn._route`); this only avoids waiting for a copy batch's write
        lock just to be refused afterwards.
        """
        row = self._catalog(tenant)
        if row is not None and row[1] == PENDING_FREEZE:
            raise TenantFrozen(tenant)

    def write(self, tenant: str, value: str) -> int:
        self._precheck_frozen(tenant)
        with self.begin() as tx:
            return tx.write(tenant, value)

    def delete(self, tenant: str, row_id: int) -> bool:
        self._precheck_frozen(tenant)
        with self.begin() as tx:
            return tx.delete(tenant, row_id)

    # --------------------------------------------------------------- reads
    def read(self, tenant: str, row_id: int, at: Optional[int] = None):
        table = self.table_of(tenant)
        if at is None:
            row = self.conn.execute(
                f"SELECT value FROM {table} WHERE tenant=? AND id=? AND death IS NULL",
                (tenant, row_id)).fetchone()
        else:
            row = self.conn.execute(
                f"SELECT value FROM {table} WHERE tenant=? AND id=? AND birth<=?"
                " AND (death IS NULL OR death>?)",
                (tenant, row_id, at, at)).fetchone()
        return None if row is None else row[0]

    def scan(self, tenant: str, at: Optional[int] = None):
        table = self.table_of(tenant)
        if at is None:
            return list(self.conn.execute(
                f"SELECT id, value FROM {table} WHERE tenant=? AND death IS NULL"
                " ORDER BY id", (tenant,)))
        return list(self.conn.execute(
            f"SELECT id, value FROM {table} WHERE tenant=? AND birth<=?"
            " AND (death IS NULL OR death>?) ORDER BY id",
            (tenant, at, at)))

    def store_of(self, tenant: str) -> str:
        return PLACE_SHARED if self.table_of(tenant) == SHARED_TABLE else PLACE_HOT

    # ------------------------------------------------------- commit records
    def records(self, after: int = 0, through: Optional[int] = None):
        sql = "SELECT body FROM _commit WHERE seq > ?"
        args: list = [after]
        if through is not None:
            sql += " AND seq <= ?"
            args.append(through)
        sql += " ORDER BY seq"
        for (body,) in self.conn.execute(sql, args):
            yield r.Record.from_json(body)

    def record_at(self, seq: int):
        row = self.conn.execute("SELECT body FROM _commit WHERE seq=?", (seq,)).fetchone()
        return None if row is None else r.Record.from_json(row[0])

    def _append(self, conn, txn_id, kind, deltas, *, place=None, copy=None):
        seq = self.store.head_seq(conn) + 1
        rec = r.Record(seq=seq, txn=txn_id, kind=kind, deltas=deltas,
                       place=place or {}, copy=copy, ts=time.time())
        conn.execute("INSERT INTO _commit(seq, txn, body) VALUES (?,?,?)",
                     (seq, txn_id, rec.to_json()))
        return rec

    # -------------------------------------------------------------- split
    def _copy_progress(self, tenant: str):
        return self.conn.execute(
            "SELECT upto, watermark, done, seq FROM _copyprog WHERE tenant=?",
            (tenant,)).fetchone()

    def split_state(self, tenant: str) -> dict:
        cat = self._catalog(tenant)
        prog = self._copy_progress(tenant)
        return {
            "placement": cat[0] if cat else PLACE_SHARED,
            "pending": cat[1] if cat else PENDING_NONE,
            "mode": cat[2] if cat else "none",
            "table": cat[3] if cat else None,
            "upto": prog[0] if prog else 0,
            "watermark": prog[1] if prog else 0,
            "done": bool(prog[2]) if prog else False,
        }

    def split_start(self, tenant: str, *, mode: str = MODE_DUAL) -> int:
        if mode not in (MODE_DUAL, MODE_FREEZE):
            raise ValueError(mode)
        conn = self.conn
        txn = str(uuid.uuid4())
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.store.catalog_row(conn, tenant)
            if row is not None and (row[1] in (PENDING_COPY, PENDING_FREEZE)
                                    or row[0] == PLACE_HOT):
                raise SplitError(f"tenant {tenant!r} is already splitting or split")
            table = self.store.create_hot_table(conn, tenant)
            watermark = conn.execute(
                "SELECT COALESCE(MAX(id),0) FROM shared WHERE tenant=?",
                (tenant,)).fetchone()[0]
            pending = PENDING_COPY if mode == MODE_DUAL else PENDING_FREEZE
            self.store.catalog_set(conn, tenant, placement=PLACE_SHARED,
                                   pending=pending, mode=mode, table_name=table)
            rec = self._append(conn, txn, "split", [],
                               copy=r.CopyStep(tenant, table, 0, watermark,
                                               watermark == 0))
            conn.execute(
                "INSERT INTO _copyprog(tenant, upto, watermark, done, seq)"
                " VALUES (?,?,?,?,?)",
                (tenant, 0, watermark, int(watermark == 0), rec.seq))
            conn.execute("COMMIT")
            return rec.seq
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def copy_batch(self, tenant: str, *, batch_size: int = 1000,
                   hook=None) -> Optional[int]:
        """Copy the next id-range.  Returns the new cursor or None if complete."""
        conn = self.conn
        txn = str(uuid.uuid4())
        conn.execute("BEGIN IMMEDIATE")
        try:
            prog = self._copy_progress(tenant)
            cat = self.store.catalog_row(conn, tenant)
            if (prog is None or cat is None
                    or cat[1] not in (PENDING_COPY, PENDING_FREEZE)):
                conn.execute("ROLLBACK")
                return None
            upto, watermark, done = prog[0], prog[1], prog[2]
            if done:
                conn.execute("ROLLBACK")
                return None
            table = cat[3]
            hi = min(watermark, upto + batch_size)
            rows = conn.execute(
                f"SELECT {ROW_COLS} FROM shared WHERE tenant=? AND id>? AND id<=?"
                " ORDER BY id", (tenant, upto, hi)).fetchall()
            # INSERT OR REPLACE reconciles ids mirrored at write time (same
            # stamps) and picks up deletions stamped after mirroring.
            conn.executemany(
                f"INSERT OR REPLACE INTO {table} VALUES (?,?,?,?,?)", rows)
            new_done = hi >= watermark
            rec = self._append(conn, txn, "copy", [],
                               copy=r.CopyStep(tenant, table, hi, watermark, new_done))
            conn.execute("UPDATE _copyprog SET upto=?, done=?, seq=? WHERE tenant=?",
                         (hi, int(new_done), rec.seq, tenant))
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        if hook is not None:
            hook(tenant, hi, new_done)
        return None if new_done else hi

    def split_copy(self, tenant: str, *, batch_size: int = 1000, hook=None,
                   between=None, max_batches: Optional[int] = None) -> int:
        batches = 0
        while max_batches is None or batches < max_batches:
            new = self.copy_batch(tenant, batch_size=batch_size, hook=hook)
            batches += 1
            if new is None:
                break
            if between is not None:
                between(tenant, new)
        return batches

    def split_cutover(self, tenant: str) -> int:
        conn = self.conn
        txn = str(uuid.uuid4())
        conn.execute("BEGIN IMMEDIATE")
        try:
            cat = self.store.catalog_row(conn, tenant)
            prog = self._copy_progress(tenant)
            if (cat is None or cat[1] not in (PENDING_COPY, PENDING_FREEZE)
                    or prog is None):
                raise SplitError(f"tenant {tenant!r} is not in a split stage")
            table, watermark = cat[3], prog[1]
            # Reconcile hot to the full shared image inside this same commit.
            image = conn.execute(
                f"SELECT {ROW_COLS} FROM shared WHERE tenant=?", (tenant,)).fetchall()
            conn.executemany(
                f"INSERT OR REPLACE INTO {table} VALUES (?,?,?,?,?)", image)
            s_ver = conn.execute(
                "SELECT id,value,birth,death FROM shared WHERE tenant=? ORDER BY id",
                (tenant,)).fetchall()
            h_ver = conn.execute(
                f"SELECT id,value,birth,death FROM {table} WHERE tenant=? ORDER BY id",
                (tenant,)).fetchall()
            if s_ver != h_ver:
                raise SplitError(f"mirror mismatch for {tenant!r}; refusing cutover")
            conn.execute("DELETE FROM shared WHERE tenant=?", (tenant,))
            self.store.catalog_set(conn, tenant, placement=PLACE_HOT,
                                   pending=PENDING_NONE, mode="none",
                                   table_name=table)
            delta = r.TenantDelta(tenant=tenant, store=PLACE_SHARED,
                                  table=SHARED_TABLE, moved=len(s_ver))
            rec = self._append(conn, txn, "cutover", [delta],
                               place={tenant: PLACE_HOT},
                               copy=r.CopyStep(tenant, table, watermark, watermark, True))
            conn.execute("DELETE FROM _copyprog WHERE tenant=?", (tenant,))
            conn.execute("COMMIT")
            return rec.seq
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def split_run(self, tenant: str, *, mode: str = MODE_DUAL, batch_size: int = 1000,
                  hook=None, between=None) -> dict:
        self.split_start(tenant, mode=mode)
        batches = self.split_copy(tenant, batch_size=batch_size, hook=hook,
                                  between=between)
        return {"batches": batches, "cutover_seq": self.split_cutover(tenant)}

    def resume_split(self, tenant: str, *, batch_size: int = 1000,
                     hook=None, between=None) -> dict:
        cat = self._catalog(tenant)
        if cat is None:
            return {"status": "not-split", "cutover_seq": None, "batches": 0}
        if cat[0] == PLACE_HOT:
            return {"status": "done", "cutover_seq": None, "batches": 0}
        if cat[1] in (PENDING_COPY, PENDING_FREEZE):
            batches = self.split_copy(tenant, batch_size=batch_size, hook=hook,
                                      between=between)
            return {"status": "resumed", "batches": batches,
                    "cutover_seq": self.split_cutover(tenant)}
        return {"status": "inconsistent"}


class Txn:
    """A write transaction that records the whole of itself."""

    def __init__(self, engine: Engine):
        self.e = engine
        self.conn = engine.conn
        self.txn_id = str(uuid.uuid4())
        self.conn.execute("BEGIN IMMEDIATE")
        self.pin = engine.store.head_seq(self.conn)
        self._deltas: Dict[str, r.TenantDelta] = {}

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None:
            self.commit()
        else:
            self.rollback()

    def _delta(self, tenant: str, store: str, table: str) -> r.TenantDelta:
        d = self._deltas.get(tenant)
        if d is None:
            d = r.TenantDelta(tenant=tenant, store=store, table=table)
            self._deltas[tenant] = d
        return d

    def _hot_table(self, tenant: str) -> str:
        row = self.e.store.catalog_row(self.conn, tenant)
        if row is None or row[3] is None:
            return self.e.store.create_hot_table(self.conn, tenant)
        return row[3]

    def _alloc(self, table: str, tenant: str) -> int:
        return self.conn.execute(
            f"SELECT COALESCE(MAX(id),0) FROM {table} WHERE tenant=?",
            (tenant,)).fetchone()[0] + 1

    def write(self, tenant: str, value: str) -> int:
        table, placement, pending, mode = self.e._route(self.conn, tenant)
        store = PLACE_SHARED if placement == PLACE_SHARED else PLACE_HOT
        d = self._delta(tenant, store, table)
        row_id = self._alloc(table, tenant)
        # head is stable: BEGIN IMMEDIATE holds the write lock.
        birth = self.e.store.head_seq(self.conn) + 1
        self.conn.execute(
            f"INSERT INTO {table}(tenant,id,value,birth,death) VALUES (?,?,?,?,NULL)",
            (tenant, row_id, value, birth))
        d.ins.append(row_id)
        if placement == PLACE_SHARED and pending == PENDING_COPY and mode == MODE_DUAL:
            hot = self._hot_table(tenant)
            self.conn.execute(
                f"INSERT INTO {hot}(tenant,id,value,birth,death) VALUES (?,?,?,?,NULL)",
                (tenant, row_id, value, birth))
            d.mirrored_ins.append(row_id)
        return row_id

    def delete(self, tenant: str, row_id: int) -> bool:
        table, placement, pending, mode = self.e._route(self.conn, tenant)
        store = PLACE_SHARED if placement == PLACE_SHARED else PLACE_HOT
        d = self._delta(tenant, store, table)
        death = self.e.store.head_seq(self.conn) + 1
        n = self.conn.execute(
            f"UPDATE {table} SET death=? WHERE tenant=? AND id=? AND death IS NULL",
            (death, tenant, row_id)).rowcount
        if n == 0:
            return False
        d.dels.append(row_id)
        if placement == PLACE_SHARED and pending == PENDING_COPY and mode == MODE_DUAL:
            # Not yet copied: the copy carries the stamp.  Already copied: the
            # mirror is stamped now (outside the copied range either way).
            hot = self._hot_table(tenant)
            self.conn.execute(
                f"UPDATE {hot} SET death=? WHERE tenant=? AND id=? AND death IS NULL",
                (death, tenant, row_id))
            d.mirrored_dels.append(row_id)
        return True

    def commit(self, kind: str = "txn") -> int:
        rec = self.e._append(self.conn, self.txn_id, kind, list(self._deltas.values()))
        self.conn.execute("COMMIT")
        return rec.seq

    def rollback(self):
        self.conn.execute("ROLLBACK")


class ReadTxn:
    """A deferred (snapshot) transaction, optionally upgrading to a write.

    Deferred transactions read from a snapshot.  If a tenant the snapshot saw is
    relocated (cutover) before the transaction writes, SQLite refuses the
    snapshot upgrade with ``SQLITE_BUSY_SNAPSHOT`` (517); we surface that as
    :class:`StaleSnapshot` so callers retry against the new placement instead of
    silently mixing the two stores.
    """

    def __init__(self, engine: Engine):
        self.e = engine
        self.conn = engine.store.connect()
        self.txn_id = str(uuid.uuid4())
        self._seen: Dict[str, str] = {}
        self._deltas: Dict[str, r.TenantDelta] = {}
        self._wrote = False
        self.conn.execute("BEGIN")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None:
            self.commit()
        else:
            self.rollback()

    def _note(self, tenant: str) -> None:
        if tenant not in self._seen:
            self._seen[tenant] = self.e.table_of(tenant)

    def read(self, tenant: str, row_id: int, at: Optional[int] = None):
        self._note(tenant)
        table = self._seen[tenant]
        if at is None:
            row = self.conn.execute(
                f"SELECT value FROM {table} WHERE tenant=? AND id=? AND death IS NULL",
                (tenant, row_id)).fetchone()
        else:
            row = self.conn.execute(
                f"SELECT value FROM {table} WHERE tenant=? AND id=? AND birth<=?"
                " AND (death IS NULL OR death>?)",
                (tenant, row_id, at, at)).fetchone()
        return None if row is None else row[0]

    def scan(self, tenant: str, at: Optional[int] = None):
        self._note(tenant)
        table = self._seen[tenant]
        if at is None:
            return list(self.conn.execute(
                f"SELECT id, value FROM {table} WHERE tenant=? AND death IS NULL"
                " ORDER BY id", (tenant,)))
        return list(self.conn.execute(
            f"SELECT id, value FROM {table} WHERE tenant=? AND birth<=?"
            " AND (death IS NULL OR death>?) ORDER BY id",
            (tenant, at, at)))

    def _upgrade(self, sql: str, args) -> None:
        try:
            self.conn.execute(sql, args)
        except sqlite3.OperationalError as exc:
            code = getattr(exc, "sqlite_errorcode", None)
            if code in (517, 5) or "locked" in str(exc):
                raise StaleSnapshot(
                    {t: self._seen[t] for t in self._seen}) from exc
            raise

    def write(self, tenant: str, value: str) -> int:
        """Write through the snapshot; raises StaleSnapshot if it moved."""
        current = self.e.table_of(tenant)
        if tenant in self._seen and self._seen[tenant] != current:
            raise StaleSnapshot({tenant: self._seen[tenant]})
        self._note(tenant)
        table = self._seen[tenant]
        row_id = self.conn.execute(
            f"SELECT COALESCE(MAX(id),0) FROM {table} WHERE tenant=?",
            (tenant,)).fetchone()[0] + 1
        birth = self.e.store.head_seq(self.conn) + 1
        self._upgrade(
            f"INSERT INTO {table}(tenant,id,value,birth,death) VALUES (?,?,?,?,NULL)",
            (tenant, row_id, value, birth))
        self._deltas.setdefault(
            tenant, r.TenantDelta(tenant=tenant, store=self.e.store_of(tenant),
                                  table=table)).ins.append(row_id)
        self._wrote = True
        return row_id

    def commit(self):
        try:
            if self._wrote:
                # Only a transaction that changed data needs a record; a pure
                # read commit leaves no row to explain.
                self.e._append(self.conn, self.txn_id, "txn",
                               list(self._deltas.values()))
            self.conn.execute("COMMIT")
        except sqlite3.OperationalError as exc:
            code = getattr(exc, "sqlite_errorcode", None)
            if code in (517, 5) or "locked" in str(exc):
                raise StaleSnapshot({t: self._seen[t] for t in self._seen}) from exc
            raise
        finally:
            self.conn.close()

    def rollback(self):
        try:
            self.conn.execute("ROLLBACK")
        finally:
            self.conn.close()

