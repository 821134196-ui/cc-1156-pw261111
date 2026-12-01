"""History-read overhead: routed live reads vs independent historical reads.

``Auditor.history(tenant, seq)`` is the independent read path: it does not trust
the routing cache and never writes.  This measures its cost at several points
around a split and compares it with a routed point read and a routed full scan.
"""

from __future__ import annotations

import json
import os
import random
import statistics
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from split.engine import Engine, MODE_DUAL
from split.audit import Auditor


def pct(v, p):
    return sorted(v)[int(round((len(v) - 1) * p))]


def main():
    D = tempfile.mkdtemp()
    db = os.path.join(D, "store.sqlite")
    eng = Engine(db)
    n = 30000
    for i in range(n):
        eng.write("hot", f"v{i}")
    start = eng.head_seq()
    # Split in batches, tracking seqs before / during / after.
    eng.split_start("hot", mode=MODE_DUAL)
    mid = None
    b = 0
    while True:
        b += 1
        new = eng.copy_batch("hot", batch_size=2000)
        if mid is None and b == 8:
            mid = eng.head_seq()
        if new is None:
            break
    cut = eng.split_cutover("hot")
    eng.write("hot", "after")
    end = eng.head_seq()

    seqs = {"before": start, "during": mid, "cutover": cut, "after": end}
    rows = {}
    with Auditor(eng.store) as a:
        for name, q in seqs.items():
            samples = []
            count = None
            for _ in range(30):
                t0 = time.perf_counter()
                r = a.history("hot", q)
                samples.append((time.perf_counter() - t0) * 1000)
                count = len(r)
            rows[name] = {"seq": q, "visible_rows": count,
                          "ms_p50": round(statistics.median(samples), 3),
                          "ms_p99": round(pct(samples, 0.99), 3)}
        # Repeatable history of a narrow range of rows is the common query.
        hist_range = []
        for _ in range(50):
            t0 = time.perf_counter()
            a.conn.execute(
                "SELECT COUNT(*) FROM %s WHERE tenant=? AND birth<=? AND (death IS NULL OR death>?)"
                % a._current_table("hot"), ("hot", cut, cut)).fetchone()
            hist_range.append((time.perf_counter() - t0) * 1000)

    routed = []
    scans = []
    for _ in range(300):
        rid = random.randint(1, n)
        t0 = time.perf_counter(); eng.read("hot", rid)
        routed.append((time.perf_counter() - t0) * 1000)
    for _ in range(30):
        t0 = time.perf_counter(); eng.scan("hot")
        scans.append((time.perf_counter() - t0) * 1000)

    out = {
        "rows": n,
        "history": rows,
        "history_count_only_ms_p50": round(statistics.median(hist_range), 3),
        "routed_point_read_ms_p50": round(statistics.median(routed), 4),
        "routed_full_scan_ms_p50": round(statistics.median(scans), 2),
    }
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
