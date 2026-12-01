"""Statement-level commit records.

A commit is explained by an immutable record.  For every tenant it touched the
record says which logical store was written (``shared`` or ``hot``), which
physical table held the rows, and exactly which row ids were inserted/deleted,
including ids mirrored into a split tenant's hot table.  A record also states
placement changes and copy progress.

The record is written inside the same SQLite transaction as the rows.  Because
the whole store is one database file, that multi-table transaction is
crash-atomic.  This was verified experimentally (see
``tests/test_sqlite_semantics.py``): SIGKILL during COMMIT never produced a
record without its rows or rows without its record, whereas multi-*file*
cross-database commits in WAL mode produced partial commits in 11 of 40 kills.
That is the reason the design uses tables inside one file rather than separate
database files.

Placement at commit ``seq`` is derived from records alone:

    placed(tenant, seq) = value of the last record <= seq whose place names it

so routing is recoverable without the ``_catalog`` cache.  The cache is
cross-checked against this replay by :mod:`split.audit`.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional

SHARED = "shared"
HOT = "hot"


def _dumps(o) -> str:
    return json.dumps(o, sort_keys=True, separators=(",", ":"))


@dataclass
class TenantDelta:
    tenant: str
    store: str                        # logical store written: "shared" | "hot"
    table: str                        # physical table name
    ins: List[int] = field(default_factory=list)
    dels: List[int] = field(default_factory=list)
    mirrored_ins: List[int] = field(default_factory=list)
    mirrored_dels: List[int] = field(default_factory=list)
    moved: int = 0                    # cutover: rows removed from shared

    def to_dict(self) -> dict:
        d = {"t": self.tenant, "s": self.store, "tb": self.table,
             "i": self.ins, "d": self.dels}
        if self.mirrored_ins:
            d["mi"] = self.mirrored_ins
        if self.mirrored_dels:
            d["md"] = self.mirrored_dels
        if self.moved:
            d["mv"] = self.moved
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "TenantDelta":
        return cls(tenant=d["t"], store=d["s"], table=d["tb"],
                   ins=d.get("i", []), dels=d.get("d", []),
                   mirrored_ins=d.get("mi", []),
                   mirrored_dels=d.get("md", []), moved=d.get("mv", 0))


@dataclass
class CopyStep:
    tenant: str
    table: str
    upto: int          # every shared row of the tenant with id <= upto is in hot
    watermark: int     # MAX(id) in shared when the split began; copy bound
    done: bool


@dataclass
class Record:
    seq: int
    txn: str
    kind: str                        # txn | split | copy | cutover
    deltas: List[TenantDelta] = field(default_factory=list)
    place: Dict[str, str] = field(default_factory=dict)   # tenant -> shared | hot
    copy: Optional[CopyStep] = None
    ts: float = 0.0

    def to_json(self) -> str:
        d = {"seq": self.seq, "txn": self.txn, "kind": self.kind,
             "delta": [x.to_dict() for x in self.deltas], "ts": round(self.ts, 6)}
        if self.place:
            d["place"] = self.place
        if self.copy is not None:
            c = self.copy
            d["copy"] = {"t": c.tenant, "tb": c.table, "upto": c.upto,
                         "wm": c.watermark, "done": c.done}
        return _dumps(d)

    @classmethod
    def from_json(cls, s: str) -> "Record":
        d = json.loads(s)
        c = d.get("copy")
        return cls(seq=d["seq"], txn=d["txn"], kind=d["kind"],
                   deltas=[TenantDelta.from_dict(x) for x in d.get("delta", [])],
                   place=d.get("place", {}),
                   copy=CopyStep(c["t"], c.get("tb"), c["upto"], c.get("wm", 0),
                                 c["done"]) if c else None,
                   ts=d.get("ts", 0.0))

    def delta_for(self, tenant: str) -> Optional[TenantDelta]:
        for x in self.deltas:
            if x.tenant == tenant:
                return x
        return None


def placement_of(tenant: str, records: List[Record]) -> str:
    place = SHARED
    for rec in records:
        if tenant in rec.place:
            place = rec.place[tenant]
    return place
