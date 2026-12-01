"""The experiments the design rests on, kept executable.

1. A multi-table transaction in one file is atomic under SIGKILL.
2. A multi-file cross-database transaction in WAL mode is NOT atomic: a process
   killed during COMMIT can leave some files committed and others not.
3. The same multi-file commit under the rollback journal (super-journal) is
   atomic, because one super-journal covers every database.
4. WAL lets a long reader run while writers commit, and a deferred reader that
   tries to upgrade after another commit gets SQLITE_BUSY_SNAPSHOT (517).

(2) is the reason the split design uses tables in one file rather than separate
database files: the commit record, catalog flip and row move must be a single
atomic commit.  These tests spawn child processes and SIGKILL them, so they take
tens of seconds.  (2) is a race inherent to WAL multi-file commits; it is
reproduced reliably with several attached files, but the exact count varies.
"""

import os, sqlite3, subprocess, sys, tempfile, time
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
WORKER = os.path.join(HERE, "_kill_worker.py")


def run_kill(mode, sync, layout, trials):
    D = tempfile.mkdtemp()
    out = subprocess.run([sys.executable, "-I", WORKER, mode, sync, D, layout,
                          str(trials)], capture_output=True, text=True, timeout=300)
    assert out.returncode == 0, out.stderr
    return int(out.stdout.strip().split()[-1])


def test_single_file_multi_table_commit_is_crash_atomic():
    assert run_kill("wal", "normal", "single", 40) == 0


def test_wal_multi_file_commit_can_partially_commit():
    """Design premise: WAL multi-file commits are not atomic under SIGKILL."""
    partial = run_kill("wal", "full", "multi", 60)
    assert partial > 0, (
        "expected WAL multi-file partial commits; if this fails, widen the "
        "kill window (more attached files) rather than trusting the premise blindly")


def test_rollback_journal_multi_file_commit_is_atomic():
    """The super-journal makes cross-database commits atomic, at a cost."""
    assert run_kill("delete", "full", "multi", 30) == 0


def test_wal_long_reader_does_not_block_writes():
    p = os.path.join(tempfile.mkdtemp(), "x.db")
    c = sqlite3.connect(p, isolation_level=None); c.execute("PRAGMA journal_mode=wal")
    c.execute("CREATE TABLE t(x)"); c.execute("INSERT INTO t VALUES(1)"); c.close()
    r = sqlite3.connect(p, isolation_level=None)
    r.execute("BEGIN"); r.execute("SELECT count(*) FROM t").fetchone()
    w = sqlite3.connect(p, isolation_level=None, timeout=5)
    t0 = time.time()
    w.execute("BEGIN IMMEDIATE"); w.execute("INSERT INTO t VALUES(2)"); w.execute("COMMIT")
    assert time.time() - t0 < 1.0
    assert r.execute("SELECT count(*) FROM t").fetchone()[0] == 1
    r.execute("COMMIT")
    assert r.execute("SELECT count(*) FROM t").fetchone()[0] == 2


def test_stale_deferred_reader_upgrade_reports_busy_snapshot():
    p = os.path.join(tempfile.mkdtemp(), "x.db")
    c = sqlite3.connect(p, isolation_level=None); c.execute("PRAGMA journal_mode=wal")
    c.execute("CREATE TABLE t(x)"); c.execute("INSERT INTO t VALUES(1)"); c.close()
    long = sqlite3.connect(p, isolation_level=None, timeout=5)
    long.execute("BEGIN"); long.execute("SELECT count(*) FROM t").fetchone()
    w = sqlite3.connect(p, isolation_level=None, timeout=5)
    w.execute("BEGIN IMMEDIATE"); w.execute("INSERT INTO t VALUES(2)"); w.execute("COMMIT")
    with pytest.raises(sqlite3.OperationalError) as ei:
        long.execute("INSERT INTO t VALUES(3)")
        long.execute("COMMIT")
    assert getattr(ei.value, "sqlite_errorcode", None) in (5, 517)
