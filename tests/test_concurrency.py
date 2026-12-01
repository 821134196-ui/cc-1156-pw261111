"""Concurrent writers: no lost updates, no unexplained commits."""
import os, sqlite3, sys, threading
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from split.engine import Engine, MODE_DUAL
from split.audit import Auditor


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "store.sqlite")


def test_many_writers_all_commits_explained(db):
    n_threads, per_thread = 6, 40
    errors = []

    def worker(tid):
        e = Engine(db)
        try:
            for i in range(per_thread):
                e.write(f"t{tid % 2}", f"{tid}-{i}")
        except Exception as exc:          # pragma: no cover
            errors.append((tid, exc))
        finally:
            e.close()

    with Engine(db) as setup:
        setup.write("seed", "x")
    ths = [threading.Thread(target=worker, args=(t,)) for t in range(n_threads)]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    assert not errors, errors
    with Engine(db) as e:
        total = sum(len(e.scan(t)) for t in ("t0", "t1"))
        assert total == n_threads * per_thread
        with Auditor(e.store) as a:
            rep = a.audit()
            assert rep.ok, rep.problems[:5]
            assert rep.commits == e.head_seq()


def test_writers_during_dual_split_never_lose_rows(db):
    with Engine(db) as e:
        for i in range(200):
            e.write("big", f"v{i}")
    stop = threading.Event()
    committed = []

    def writer():
        w = Engine(db)
        i = 0
        while not stop.is_set():
            try:
                rid = w.write("big", f"c{i}")
                committed.append((rid, f"c{i}"))
            except (sqlite3.OperationalError,) as exc:
                if "locked" not in str(exc):
                    raise
            i += 1
        w.close()

    th = threading.Thread(target=writer)
    th.start()
    with Engine(db) as e:
        e.split_run("big", mode=MODE_DUAL, batch_size=25)
    stop.set()
    th.join()
    with Engine(db) as e:
        # Every concurrently committed write is present, exactly once.
        for rid, val in committed:
            assert e.read("big", rid) == val, (rid, val)
        ids = [r[0] for r in e.scan("big")]
        assert len(ids) == len(set(ids))
        with Auditor(e.store) as a:
            assert a.audit().ok
