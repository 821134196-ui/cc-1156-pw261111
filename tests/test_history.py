"""Point-in-time reads must be identical regardless of where the tenant lives."""
import os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from split.engine import Engine, MODE_DUAL
from split.audit import Auditor


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "store.sqlite")


def test_history_matches_across_cutover(db):
    with Engine(db) as e:
        for i in range(30):
            e.write("t", f"v{i}")
        s_before = e.head_seq()
        expected_before = e.scan("t", at=s_before)
        e.split_run("t", mode=MODE_DUAL, batch_size=10)
        s_after = e.head_seq()
        # Same seq, now served from the hot table.
        assert e.scan("t", at=s_before) == expected_before
        with Auditor(e.store) as a:
            assert a.history("t", s_before) == expected_before
            assert a.history("t", s_after) == expected_before


def test_history_through_deletions_and_reinserts(db):
    with Engine(db) as e:
        for i in range(10):
            e.write("t", f"v{i}")
        s1 = e.head_seq()
        e.delete("t", 4)          # id 4 holds value v3
        s2 = e.head_seq()
        e.write("t", "v10")
        s3 = e.head_seq()
        assert [r for r in e.scan("t", at=s1) if r[0] == 4][0][1] == "v3"
        assert all(r[0] != 4 for r in e.scan("t", at=s2))
        assert len(e.scan("t", at=s3)) == len(e.scan("t", at=s2)) + 1
        # Split after all this; all three historical views survive.
        e.split_run("t", mode=MODE_DUAL, batch_size=5)
        with Auditor(e.store) as a:
            assert [r for r in a.history("t", s1) if r[0] == 4][0][1] == "v3"
            assert all(r[0] != 4 for r in a.history("t", s2))
            assert len(a.history("t", s3)) == 10   # 10 minus 1 deleted plus 1 new


def test_history_is_tenant_isolated(db):
    with Engine(db) as e:
        e.write("a", "a0"); e.write("b", "b0")
        s = e.head_seq()
        e.write("a", "a1")
        with Auditor(e.store) as a:
            assert a.history("a", s) == [(1, "a0")]
            assert a.history("b", s) == [(1, "b0")]


def test_history_before_split_of_empty_tenant(db):
    with Engine(db) as e:
        e.write("x", "first")
        s = e.head_seq()
        with Auditor(e.store) as a:
            assert a.history("never", s) == []
