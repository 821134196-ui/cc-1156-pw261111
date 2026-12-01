"""Compare the two split strategies on write volume, pause and history-read cost.

Strategies
----------
dual   : writers keep running through the whole split; every write to the
         tenant while it is pending is applied to shared and mirrored to the
         hot table in the same commit.  No intended pause; cost is extra
         physical row-writes.
freeze : writers to the tenant are refused for the duration of the copy; the
         copy runs with no concurrent writers.  No mirror volume; cost is the
         pause and the refused/retried writes.

The copy window is stretched with a per-batch delay so the concurrent load is
representative (large tenants cannot be moved in milliseconds).  Both strategies
end in the same state and are audited.

Measurements
------------
write volume   : user row writes, physical row writes (shared + mirror), rows
                 moved by the copy.
pause          : wall time each tenant write attempt spends before succeeding or
                 being refused (p50/p99/max/total) and the refusal count.
history lookup : ``Auditor.history`` latency (independent read path) over seqs
                 spanning before/during/after the split, compared with routed
                 point reads.
"""

from __future__ import annotations

import json
import os
import random
import sqlite3
import statistics
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from split.engine import Engine, MODE_DUAL, MODE_FREEZE, TenantFrozen, SplitError
from split.audit import Auditor


def pct(values, p):
    if not values:
        return float("nan")
    k = int(round((len(values) - 1) * p))
    return sorted(values)[k]


def run_strategy(strategy, *, rows_per_tenant=20000, batch_size=1000,
                 batch_delay_s=0.01, n_other=2, seed=7):
    random.seed(seed)
    D = tempfile.mkdtemp()
    db = os.path.join(D, "store.sqlite")
    eng = Engine(db)
    weng = Engine(db)
    target = "big"
    for i in range(rows_per_tenant):
        eng.write(target, f"v{i}")
    others = [f"other{i}" for i in range(n_other)]
    for t in others:
        for i in range(200):
            eng.write(t, f"{t}-{i}")

    start_seq = eng.head_seq()

    pauses = []          # seconds per tenant write attempt
    refusals = 0
    other_writes = 0
    stop = threading.Event()

    def writer():
        nonlocal refusals, other_writes
        i = 0
        while not stop.is_set():
            # alternate: one write to the splitting tenant, one to another
            t0 = time.perf_counter()
            try:
                weng.write(target, f"concurrent-{i}")
                pauses.append(time.perf_counter() - t0)
            except (TenantFrozen, SplitError):
                refusals += 1
                pauses.append(time.perf_counter() - t0)
            except sqlite3.OperationalError:
                refusals += 1
                pauses.append(time.perf_counter() - t0)
            try:
                weng.write(random.choice(others), f"o{i}")
                other_writes += 1
            except sqlite3.OperationalError:
                pass
            i += 1

    th = threading.Thread(target=writer, daemon=True)
    th.start()

    mode = MODE_DUAL if strategy == "dual" else MODE_FREEZE
    t_start = time.perf_counter()
    eng.split_start(target, mode=mode)
    batches = 0
    while True:
        batches += 1
        new = eng.copy_batch(target, batch_size=batch_size)
        if new is None:
            break
        if batch_delay_s:
            time.sleep(batch_delay_s)
    copy_s = time.perf_counter() - t_start
    stop.set()
    th.join(timeout=5)

    cut_t0 = time.perf_counter()
    cutover_seq = eng.split_cutover(target)
    cut_ms = (time.perf_counter() - cut_t0) * 1000
    end_seq = eng.head_seq()

    # Derive write volume from records (authoritative), counting the target
    # tenant only: "concurrent_user_row_writes" is writes the workload aimed at
    # the tenant, "physical_row_writes" is rows physically written for it.
    user_writes = physical = mirror_ins = mirror_dels = 0
    for rec in eng.records(after=start_seq, through=end_seq):
        for d in rec.deltas:
            if d.tenant != target:
                continue
            n = len(d.ins) + len(d.dels)
            user_writes += n
            physical += n + len(d.mirrored_ins) + len(d.mirrored_dels)
            mirror_ins += len(d.mirrored_ins)
            mirror_dels += len(d.mirrored_dels)
    rows_moved = len(eng.scan(target))

    hist_lat = []
    with Auditor(eng.store) as aud:
        seqs = [start_seq, (start_seq + cutover_seq) // 2, cutover_seq - 1,
                cutover_seq, end_seq]
        for q in seqs:
            for _ in range(25):
                t0 = time.perf_counter()
                aud.history(target, q)
                hist_lat.append((time.perf_counter() - t0) * 1000)
    routed = []
    for _ in range(300):
        rid = random.randint(1, rows_per_tenant)
        t0 = time.perf_counter(); eng.read(target, rid)
        routed.append((time.perf_counter() - t0) * 1000)

    with Auditor(eng.store) as a:
        assert a.audit().ok, a.audit().problems

    res = {
        "strategy": strategy,
        "copy_rows_moved": rows_moved,
        "batches": batches,
        "copy_window_s": round(copy_s, 3),
        "cutover_ms": round(cut_ms, 2),
        "concurrent_user_row_writes": user_writes,
        "physical_row_writes": physical,
        "mirror_row_writes": mirror_ins + mirror_dels,
        "extra_physical_pct": round(100 * (physical - user_writes) / max(user_writes, 1), 1),
        "other_tenant_writes": other_writes,
        "tenant_writer_refusals": refusals,
        "tenant_attempts": len(pauses),
        "pause_p50_ms": round(pct(pauses, 0.5) * 1000, 3),
        "pause_p99_ms": round(pct(pauses, 0.99) * 1000, 3),
        "pause_max_ms": round((max(pauses) if pauses else 0) * 1000, 2),
        "pause_total_ms": round(sum(pauses) * 1000, 1),
        "history_ms_p50": round(statistics.median(hist_lat), 3),
        "history_ms_p99": round(pct(hist_lat, 0.99), 3),
        "point_read_ms_p50": round(statistics.median(routed), 4),
    }
    eng.close(); weng.close()
    return res


def main():
    rounds = int(os.environ.get("BENCH_ROUNDS", "3"))
    agg = {"dual": [], "freeze": []}
    for _ in range(rounds):
        for s in ("dual", "freeze"):
            agg[s].append(run_strategy(s))

    def med(d, key):
        return round(statistics.median(x[key] for x in d), 3)

    summary = {}
    for s, runs in agg.items():
        summary[s] = {k: med(runs, k) for k in runs[0]
                      if isinstance(runs[0][k], (int, float))}
        summary[s]["strategy"] = s
    print(json.dumps({"runs": agg, "median": summary}, indent=2))


if __name__ == "__main__":
    main()
