"""Child process: run a split and optionally die mid-publish.

argv: db_path tenant mode max_batches die_at_batch
`die_at_batch` >= 0 calls os._exit(66) once the copy cursor reaches that id;
`max_batches` > 0 stops the copy after that many batches (no cutover).
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from split.engine import Engine

db, tenant, mode = sys.argv[1], sys.argv[2], sys.argv[3]
max_batches = int(sys.argv[4])
die_at = int(sys.argv[5])

def die_hook(t, upto, done):
    if die_at >= 0 and upto >= die_at:
        os._exit(66)

with Engine(db) as e:
    e.split_start(tenant, mode=mode)
    if die_at == 0 and max_batches == 0:
        os._exit(66)          # die immediately after the split-begin commit
    e.split_copy(tenant, batch_size=10, hook=die_hook,
                 max_batches=(max_batches if max_batches > 0 else None))
    if die_at < 0 and max_batches <= 0:
        e.split_cutover(tenant)
