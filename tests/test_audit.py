"""The independent read path must catch breaks and verify every commit."""
import os, sqlite3, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from split.engine import Engine, MODE_DUAL
from split.audit import Auditor


def build(db):
    e = Engine(db)
    for i in range(40):
        e.write("t", f"v{i}")
    for i in range(10):
        e.write("stay", f"s{i}")
    e.split_run("t", mode=MODE_DUAL, batch_size=7)
    e.write("t", "post")
    e.write("stay", "post-s")
    return e


def test_audit_verifies_every_commit(db):
    e = build(db)
    with Auditor(e.store) as a:
        rep = a.audit()
    assert rep.ok
    # every commit produced exactly one record, all validated
    assert rep.commits == e.head_seq()
    e.close()


def test_audit_detects_missing_insert(db):
    e = build(db)
    e.close()
    # Corrupt: drop a row the log says was inserted.
    c = sqlite3.connect(db, isolation_level=None)
    c.execute("DELETE FROM shared WHERE tenant='stay' AND id=1")
    c.close()
    with Engine(db) as e2, Auditor(e2.store) as a:
        rep = a.audit()
    assert not rep.ok
    assert any(p.kind == "missing-insert" for p in rep.problems)


def test_audit_detects_wrong_birth(db):
    e = build(db)
    e.close()
    c = sqlite3.connect(db, isolation_level=None)
    c.execute("UPDATE shared SET birth=999 WHERE tenant='stay' AND id=2")
    c.close()
    with Engine(db) as e2, Auditor(e2.store) as a:
        rep = a.audit()
    assert any(p.kind == "birth-mismatch" for p in rep.problems)


def test_audit_detects_catalog_disagreement(db):
    e = build(db)
    e.close()
    c = sqlite3.connect(db, isolation_level=None)
    c.execute("UPDATE _catalog SET placement='shared' WHERE tenant='t'")
    c.close()
    with Engine(db) as e2, Auditor(e2.store) as a:
        rep = a.audit()
    assert any(p.kind == "catalog-disagrees" for p in rep.problems)


def test_audit_detects_cutover_left_shared(db):
    e = build(db)
    e.close()
    c = sqlite3.connect(db, isolation_level=None)
    # Re-create one shared row that should have been removed at cutover.
    c.execute("INSERT INTO shared VALUES ('t', 1, 'ghost', 1, NULL)")
    c.close()
    with Engine(db) as e2, Auditor(e2.store) as a:
        rep = a.audit()
    assert any(p.kind == "cutover-left-shared-rows" for p in rep.problems)


def test_audit_incremental(db):
    e = build(db)
    cut = e.head_seq()
    e.write("t", "more1")
    e.write("t", "more2")
    with Auditor(e.store) as a:
        rep = a.audit(after=cut)
        assert rep.ok
        assert rep.commits == 2
        # placement is seeded from records before `after`, so catalog checks
        # still see 't' as hot.
        assert not rep.problems
    e.close()


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "store.sqlite")


def test_audit_detects_unexplained_row(db):
    """A row with no insert record (bypassing the engine) must be caught."""
    e = build(db)
    e.close()
    c = sqlite3.connect(db, isolation_level=None)
    # Insert a row directly, as a writer that ignored the commit log would.
    c.execute("INSERT INTO shared(tenant,id,value,birth,death) "
              "VALUES ('stay', 9999, 'rogue', 1, NULL)")
    c.close()
    with Engine(db) as e2, Auditor(e2.store) as a:
        rep = a.audit()
    assert any(p.kind in ("unexplained-row", "birth-record-mismatch")
               for p in rep.problems), rep.problems


def test_audit_detects_unexplained_delete(db):
    e = build(db)
    e.close()
    c = sqlite3.connect(db, isolation_level=None)
    c.execute("UPDATE shared SET death=777 WHERE tenant='stay' AND id=1")
    c.close()
    with Engine(db) as e2, Auditor(e2.store) as a:
        rep = a.audit()
    assert any(p.kind == "unexplained-delete" for p in rep.problems), rep.problems


def test_every_commit_is_validated_by_independent_read_path(db):
    """After each commit, an independent read-only connection re-checks it."""
    e = Engine(db)
    for i in range(15):
        e.write("t", f"v{i}")
    e.split_start("t", mode=MODE_DUAL)
    audit_seq = e.head_seq()
    with Auditor(e.store) as a:
        steps = 0
        for i in range(15):
            e.write("stay", f"x{i}")
            a.conn.execute("PRAGMA query_only=ON")   # independent path cannot write
            rep = a.audit(after=audit_seq)
            audit_seq = rep.checked_through
            assert rep.ok, rep.problems
            assert rep.commits >= 1
            steps += 1
        for i in range(3):
            e.copy_batch("t", batch_size=5)
            rep = a.audit(after=audit_seq)
            audit_seq = rep.checked_through
            assert rep.ok, rep.problems
            steps += 1
        e.split_cutover("t")
        rep = a.audit(after=audit_seq)
        assert rep.ok, rep.problems
        assert steps >= 18
    e.close()
