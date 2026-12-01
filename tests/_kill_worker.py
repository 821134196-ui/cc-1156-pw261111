"""SIGKILL atomicity worker for tests/test_sqlite_semantics.py.

Layouts:
  single : one file, three tables, one transaction writes all three
  multi  : five attached database files, one transaction writes all five
"""
import os, random, signal, sqlite3, subprocess, sys, time

mode, sync, D, layout, trials = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5])
NF = 5  # number of attached files for the multi-file layout


def connect():
    if layout == "single":
        c = sqlite3.connect(os.path.join(D, "one.db"), isolation_level=None, timeout=30)
        c.execute(f"PRAGMA journal_mode={mode}")
        c.execute(f"PRAGMA synchronous={sync}")
        for n in ("a", "b", "l"):
            c.execute(f"CREATE TABLE IF NOT EXISTS {n}(token INTEGER)")
        return c
    c = sqlite3.connect(os.path.join(D, "m0.db"), isolation_level=None, timeout=30)
    for i in range(1, NF):
        c.execute("ATTACH ? AS f%d" % i, (os.path.join(D, f"m{i}.db"),))
    names = ["main"] + ["f%d" % i for i in range(1, NF)]
    for n in names:
        c.execute(f"PRAGMA {n}.journal_mode={mode}")
        c.execute(f"PRAGMA {n}.synchronous={sync}")
        c.execute(f"CREATE TABLE IF NOT EXISTS {n}.t(token INTEGER)")
    return c


if len(sys.argv) > 6 and sys.argv[6] == "run":
    c = connect()
    print("R", flush=True)
    i = 0
    names = (["a", "b", "l"] if layout == "single"
             else ["main"] + ["f%d" % j for j in range(1, NF)])
    while True:
        c.execute("BEGIN")
        for n in names:
            c.execute(f"INSERT INTO {n}.t VALUES(?)", (i,))
        c.execute("COMMIT")
        i += 1


def read_all():
    if layout == "single":
        c = sqlite3.connect(os.path.join(D, "one.db"), isolation_level=None)
        return {n: set(r[0] for r in c.execute(f"SELECT token FROM {n}")) for n in ("a", "b", "l")}
    out = {}
    for i in range(NF):
        c = sqlite3.connect(os.path.join(D, f"m{i}.db"), isolation_level=None)
        out[i] = set(r[0] for r in c.execute("SELECT token FROM t"))
        c.close()
    return out


random.seed(9)
for f in os.listdir(D):
    os.unlink(os.path.join(D, f))
connect().close()
partial = 0
for _ in range(trials):
    p = subprocess.Popen([sys.executable, "-I", os.path.abspath(__file__),
                          mode, sync, D, layout, str(trials), "run"],
                         stdout=subprocess.PIPE)
    p.stdout.readline()
    time.sleep(random.uniform(0.0005, 0.010))
    p.send_signal(signal.SIGKILL)
    p.wait()
    sets = read_all()
    if len({frozenset(v) for v in sets.values()}) != 1:
        partial += 1
    for f in os.listdir(D):
        os.unlink(os.path.join(D, f))
    connect().close()
print("partial", partial)
