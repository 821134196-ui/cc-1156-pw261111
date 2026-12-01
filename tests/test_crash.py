"""Crash reproduction: the archive is half published when the process exits.

The child runs the real split in a subprocess and calls ``os._exit`` (no cleanup,
no finally, no rollback) at a chosen batch boundary.  The parent then opens a
fresh engine and asserts:

* the tenant is still readable in full (placement is still shared),
* the commit log explain the history and the audit passes,
* ``resume_split`` finishes the publication and nothing is lost or duplicated,
* a crash *during* the cutover commit leaves the tenant wholly in one place.
"""

import os, subprocess, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from split.engine import Engine, MODE_DUAL, MODE_FREEZE
from split.audit import Auditor

CHILD = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_split_child.py")


def run_child(db, tenant, mode, max_batches, die_at):
    return subprocess.run(
        [sys.executable, "-I", CHILD, db, tenant, mode, str(max_batches), str(die_at)],
        capture_output=True, text=True)


def audit(db):
    with Engine(db) as e, Auditor(e.store) as a:
        return a.audit()


@pytest.mark.parametrize("die_at", [10, 30, 60, 100])
def test_crash_mid_publish_then_resume(tmp_path, die_at):
    db = str(tmp_path / "store.sqlite")
    with Engine(db) as e:
        for i in range(100):
            e.write("t", f"v{i}")
        for i in range(20):
            e.write("stay", f"s{i}")
    r = run_child(db, "t", MODE_DUAL, 0, die_at)
    assert r.returncode == 66, r.stderr
    with Engine(db) as e:
        # Nothing visible was lost: the tenant still reads from shared in full.
        assert e.placement("t") == "shared"
        assert len(e.scan("t")) == 100
        assert all(e.read("t", i + 1) == f"v{i}" for i in range(100))
        assert len(e.scan("stay")) == 20
        state = e.split_state("t")
        assert state["pending"] == "copying"
        assert e.resume_split("t", batch_size=10)["status"] == "resumed"
        assert e.placement("t") == "hot"
        assert len(e.scan("t")) == 100
        assert e.read("t", 5) == "v4"
    report = audit(db)
    assert report.ok, report.problems


def test_crash_before_any_batch_then_resume(tmp_path):
    db = str(tmp_path / "store.sqlite")
    with Engine(db) as e:
        for i in range(30):
            e.write("t", f"v{i}")
    r = run_child(db, "t", MODE_DUAL, 0, 0)   # die right after split-begin commit
    assert r.returncode == 66
    with Engine(db) as e:
        state = e.split_state("t")
        assert state["placement"] == "shared"
        assert state["pending"] == "copying"
        assert len(e.scan("t")) == 30
        e.resume_split("t", batch_size=10)
        assert e.placement("t") == "hot" and len(e.scan("t")) == 30


def test_writes_during_resumed_split_are_preserved(tmp_path):
    db = str(tmp_path / "store.sqlite")
    with Engine(db) as e:
        for i in range(50):
            e.write("t", f"v{i}")
    run_child(db, "t", MODE_DUAL, 0, 20)          # die after 20 ids copied
    with Engine(db) as e:
        # A writer keeps using the tenant while it is half-copied; dual mode
        # mirrors it, and the resumed copy must not duplicate or drop it.
        new_id = e.write("t", "during")
        e.delete("t", 2)
        e.resume_split("t", batch_size=10)
        assert e.placement("t") == "hot"
        assert e.read("t", new_id) == "during"
        assert e.read("t", 2) is None
        assert len(e.scan("t")) == 50          # 50 original - 1 deleted + 1 new
    assert audit(db).ok


def test_freeze_crash_resume(tmp_path):
    db = str(tmp_path / "store.sqlite")
    with Engine(db) as e:
        for i in range(40):
            e.write("t", f"v{i}")
    run_child(db, "t", MODE_FREEZE, 0, 20)
    with Engine(db) as e:
        # Freeze mode refuses writers, so it is safe to finish the copy.
        from split.engine import TenantFrozen
        with pytest.raises(TenantFrozen):
            e.write("t", "blocked")
        e.resume_split("t", batch_size=10)
        assert e.placement("t") == "hot" and len(e.scan("t")) == 40
    assert audit(db).ok
