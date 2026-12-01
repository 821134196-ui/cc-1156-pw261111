import sys
import pytest
sys.path.insert(0, "/workspace")
from split.engine import Engine, MODE_DUAL, MODE_FREEZE, TenantFrozen, StaleSnapshot
from split.audit import Auditor


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "store.sqlite")


def fresh_engine(path):
    e = Engine(path)
    return e


def seed(e, tenant, n, start=0):
    for i in range(start, start + n):
        e.write(tenant, f"{tenant}-v{i}")


def audit_ok(e):
    with Auditor(e.store) as a:
        rep = a.audit()
    return rep


def test_records_explain_multi_tenant_txn(db):
    with Engine(db) as e:
        seed(e, "a", 3)
        seed(e, "b", 3)
        tx = e.begin()
        ia = tx.write("a", "a-new")
        ib = tx.write("b", "b-new")
        seq = tx.commit()
        assert seq == e.head_seq()
        rec = e.record_at(seq)
        assert rec.kind == "txn"
        da, db_ = rec.delta_for("a"), rec.delta_for("b")
        assert da is not None and db_ is not None
        assert da.ins == [ia] and db_.ins == [ib]
        rep = audit_ok(e)
        assert rep.ok, rep.problems


def test_dual_split_preserves_all_rows_and_history(db):
    with Engine(db) as e:
        seed(e, "hot", 50)
        seed(e, "stay", 10)
        before = {i: e.read("hot", i) for i in range(1, 51)}
        cut = e.split_run("hot", mode=MODE_DUAL, batch_size=7)
        assert e.placement("hot") == "hot"
        after = {i: e.read("hot", i) for i in range(1, 51)}
        assert before == after
        assert len(e.scan("stay")) == 10
        s = cut["cutover_seq"]
        # History at s-1 is identical to history at s: relocation changed no
        # visible row, only where it is stored.
        with Auditor(e.store) as a:
            assert a.history("hot", s - 1) == a.history("hot", s)
        assert audit_ok(e).ok


def test_dual_split_concurrent_writes_mid_split(db):
    with Engine(db) as e, Engine(db) as other:
        seed(e, "t", 40)
        e.split_start("t", mode=MODE_DUAL)
        e.split_copy("t", batch_size=10, max_batches=1)
        # Deleting an already-copied row must update the mirror.
        assert e.delete("t", 3)
        # A transaction opened while copying: touches the pending tenant and one
        # staying shared; both must be explained by one record.  The copy and
        # delete above are committed, so this transaction can begin.
        long = other.begin()
        id_t = long.write("t", "late-A")
        id_s = long.write("stay", "stay-A")
        seq = long.commit()
        rec = e.record_at(seq)
        dt = rec.delta_for("t")
        assert dt.ins == [id_t]
        assert id_t in dt.mirrored_ins
        assert rec.delta_for("stay").ins == [id_s]
        e.split_copy("t", batch_size=10)
        e.split_cutover("t")
        assert e.read("t", id_t) == "late-A"
        assert e.read("t", 3) is None
        assert e.read("stay", id_s) == "stay-A"
        assert audit_ok(e).ok


def test_freeze_mode_refuses_writers_then_moves(db):
    with Engine(db) as e:
        seed(e, "t", 30)
        e.split_start("t", mode=MODE_FREEZE)
        with pytest.raises(TenantFrozen):
            e.write("t", "blocked")
        # Writes to other tenants are unaffected.
        e.write("other", "ok")
        e.split_copy("t", batch_size=5)
        e.split_cutover("t")
        assert len(e.scan("t")) == 30
        e.write("t", "after")
        assert len(e.scan("t")) == 31
        assert audit_ok(e).ok


def test_stale_snapshot_is_detected_not_silently_written(db):
    with Engine(db) as e:
        seed(e, "t", 20)
        snap = e.begin_read()
        assert len(snap.scan("t")) == 20
        e.split_run("t", mode=MODE_DUAL, batch_size=5)
        with pytest.raises(StaleSnapshot):
            snap.write("t", "stale")
        snap.rollback()
        # A fresh snapshot works and its write is recorded and audited.
        snap2 = e.begin_read()
        snap2.write("t", "fresh")
        snap2.commit()
        assert audit_ok(e).ok


def test_versioned_history_survives_deletes(db):
    with Engine(db) as e:
        seed(e, "t", 10)
        s1 = e.head_seq()
        assert len(e.scan("t", at=s1)) == 10
        e.delete("t", 4)
        s2 = e.head_seq()
        assert len(e.scan("t", at=s2)) == 9
        assert e.read("t", 4, at=s1) == "t-v3"
        assert e.read("t", 4, at=s2) is None
        e.split_run("t", mode=MODE_DUAL, batch_size=4)
        assert e.read("t", 4, at=s1) == "t-v3"      # still readable from hot
        assert e.read("t", 4, at=s2) is None
