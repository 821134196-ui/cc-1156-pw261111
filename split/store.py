"""Low-level storage: one database file, versioned rows, commit log, catalog.

Physical layout (all in one file)
---------------------------------
* ``shared(tenant, id, value, birth, death)``                — shared hot table
* ``hot_<slug>_<hash>(tenant, id, value, birth, death)``      — one table per split tenant
* ``_commit(seq, txn, body)``                                 — immutable commit records
* ``_catalog(tenant, placement, pending, mode, table_name, epoch)`` — routing cache
* ``_copyprog(tenant, upto, watermark, done, seq)``           — durable copy cursor

Rows are versioned, never updated in place: ``birth`` is the commit seq that
created the row, ``death`` the seq that deleted it (NULL while live).  Ids are
allocated as ``MAX(id)+1`` over *all* versions, so they are never reused and a
row id identifies exactly one version.  A tenant's history is therefore the
visibility query ``birth <= seq AND (death IS NULL OR death > seq)`` and it
survives relocation untouched: cutover copies versions verbatim, stamps included.

One file, not several, is a correctness requirement.  Experiment
(``tests/test_sqlite_semantics.py``): a multi-*table* transaction in one file
stayed atomic under SIGKILL in every trial, while a multi-*file* cross-database
commit in WAL mode produced partially committed transactions in 11 of 40
kill-during-COMMIT trials.  The split protocol needs the commit record, the
catalog flip and the row moves to be one atomic commit, so the stores are tables
in a single file.
"""

from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import threading

SHARED_TABLE = "shared"
ROW_COLS = "tenant, id, value, birth, death"


def hot_table_name(tenant: str) -> str:
    slug = re.sub(r"[^a-z0-9_]", "_", tenant.lower())
    digest = hashlib.sha1(tenant.encode("utf-8")).hexdigest()[:8]
    return f"hot_{slug}_{digest}"


class Store:
    def __init__(self, path: str, *, journal_mode: str = "wal",
                 synchronous: str = "normal", busy_timeout_ms: int = 30000):
        self.path = os.path.abspath(path)
        self.journal_mode = journal_mode
        self.synchronous = synchronous
        self.busy_timeout_ms = busy_timeout_ms
        self._init_lock = threading.Lock()
        self._ready = False
        self.ensure_schema()

    # ---------------------------------------------------------------- setup
    def connect(self, *, query_only: bool = False) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, isolation_level=None,
                               timeout=self.busy_timeout_ms / 1000.0,
                               check_same_thread=False)
        conn.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms}")
        conn.execute(f"PRAGMA journal_mode={self.journal_mode}")
        conn.execute(f"PRAGMA synchronous={self.synchronous}")
        conn.execute("PRAGMA foreign_keys=OFF")
        if query_only:
            conn.execute("PRAGMA query_only=ON")
        return conn

    def ensure_schema(self) -> None:
        if self._ready:
            return
        with self._init_lock:
            if self._ready:
                return
            # journal_mode=WAL is persistent per file; setting it is idempotent.
            boot = sqlite3.connect(self.path, isolation_level=None,
                                   timeout=self.busy_timeout_ms / 1000.0)
            try:
                boot.execute(f"PRAGMA journal_mode={self.journal_mode}")
            finally:
                boot.close()
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS shared ("
                    " tenant TEXT NOT NULL, id INTEGER NOT NULL, value TEXT,"
                    " birth INTEGER NOT NULL, death INTEGER,"
                    " PRIMARY KEY (tenant, id))")
                conn.execute("CREATE INDEX IF NOT EXISTS shared_birth ON shared(tenant, birth)")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS _commit ("
                    " seq INTEGER PRIMARY KEY, txn TEXT NOT NULL, body TEXT NOT NULL)")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS _catalog ("
                    " tenant TEXT PRIMARY KEY, placement TEXT NOT NULL,"
                    " pending TEXT NOT NULL DEFAULT 'none',"
                    " mode TEXT NOT NULL DEFAULT 'none',"
                    " table_name TEXT, epoch INTEGER NOT NULL DEFAULT 0)")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS _copyprog ("
                    " tenant TEXT PRIMARY KEY, upto INTEGER NOT NULL,"
                    " watermark INTEGER NOT NULL, done INTEGER NOT NULL,"
                    " seq INTEGER NOT NULL)")
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()
            self._ready = True

    # ------------------------------------------------------------- helpers
    def create_hot_table(self, conn: sqlite3.Connection, tenant: str) -> str:
        name = hot_table_name(tenant)
        conn.execute(
            f"CREATE TABLE IF NOT EXISTS {name} ("
            " tenant TEXT NOT NULL, id INTEGER NOT NULL, value TEXT,"
            " birth INTEGER NOT NULL, death INTEGER,"
            " PRIMARY KEY (tenant, id))")
        conn.execute(f"CREATE INDEX IF NOT EXISTS {name}_birth ON {name}(tenant, birth)")
        return name

    def head_seq(self, conn: sqlite3.Connection) -> int:
        return conn.execute("SELECT COALESCE(MAX(seq), 0) FROM _commit").fetchone()[0]

    def catalog_row(self, conn, tenant):
        return conn.execute(
            "SELECT placement, pending, mode, table_name, epoch"
            " FROM _catalog WHERE tenant=?", (tenant,)).fetchone()

    def catalog_set(self, conn, tenant, *, placement=None, pending=None,
                    mode=None, table_name=None) -> None:
        row = self.catalog_row(conn, tenant)
        if row is None:
            conn.execute(
                "INSERT INTO _catalog(tenant, placement, pending, mode, table_name, epoch)"
                " VALUES (?,?,?,?,?,1)",
                (tenant, placement or "shared", pending or "none",
                 mode or "none", table_name))
        else:
            conn.execute(
                "UPDATE _catalog SET placement=COALESCE(?,placement),"
                " pending=COALESCE(?,pending), mode=COALESCE(?,mode),"
                " table_name=COALESCE(?,table_name), epoch=epoch+1"
                " WHERE tenant=?",
                (placement, pending, mode, table_name, tenant))

    def table_exists(self, conn, name: str) -> bool:
        return conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (name,)).fetchone() is not None
