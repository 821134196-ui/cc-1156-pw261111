# 拆表实验：路由、双向引用校验、历史读取，以及双写/冻结策略对比

本地 SQLite 数据库，把高用量租户从共享表拆到独立表。目标：拆表期间，一个
事务既能访问待拆租户，也能写留在共享表里的租户，**提交记录必须仍能解释整个事务**。

## 结论先行

1. **存储必须是同一个数据库文件里的多张表，而不是多个数据库文件。**
   实验（`tests/test_sqlite_semantics.py`）显示：同一文件内的多表事务在
   SIGKILL 下 40/40 次保持原子；WAL 模式下的**跨文件**多库事务在同样条件下
   会**部分提交**（5 个库、60 次强杀中稳定出现：主库已提交、部分附库未提交；
   3 库时约 11/40）。拆表要求"提交记录 + 目录翻转 + 行搬迁"是同一个原子
   提交，所以只能用同文件多表。
   跨文件+回滚日志（super-journal）虽原子，但把所有写串行化：两库提交在
   `synchronous=FULL` 下约 27 txn/s，WAL 约 71 txn/s，异步 WAL 可达数万 txn/s。
   不适合在线拆表。
2. **版本化行 + 提交记录合二为一。** 每行带 `birth`/`death`（提交序号），
   搬迁时原样复制版本戳，历史读取点分前后一致。提交记录在**同一事务内**写入，
   因此"记录存在 ⇔ 工作存在"。
3. **双写（dual）无停顿但有额外写量**；**冻结（freeze）零额外写量但要停顿并
   拒绝写入**。基准数据见下。
4. **长事务与 cutover 的冲突可检测**：延迟读事务在 cutover 后尝试升级写，
   SQLite 返回 `SQLITE_BUSY_SNAPSHOT`(517)，引擎抛出 `StaleSnapshot`，调用方
   重试。不会静默写错位置。

## 目录

```
split/store.py   物理层：同一文件、版本化行、_commit/_catalog/_copyprog
split/records.py 提交记录与复制进度的不可变表示
split/engine.py  路由、多租户事务、拆表协议（start/copy/cutover/resume）
split/audit.py   独立只读连接：逐提交校验 + 历史读取
tests/           语义、核心、崩溃、审计、历史、并发测试
bench/           双写 vs 冻结对比；历史读取开销
docs/            本文与基准结果
```

## 关键设计

### 路由

- `_catalog(tenant -> placement, pending, mode, table_name)` 是缓存。
- 权威答案是**重放提交记录**里最后一条 `place`（`split.records.placement_of`），
  审计器对每条提交校验目录与记录一致（`catalog-disagrees`）。
- `shared` 表存所有共享租户；每个已拆租户一张 `hot_<slug>_<hash>` 表，
  结构相同：`(tenant, id, value, birth, death)`。

### 一个事务写待拆租户 + 共享租户

事务在一张连接上 `BEGIN IMMEDIATE`，可同时写 `shared` 与任意 `hot_*` 表以及
`_commit`。记录里按租户列出 `store`、物理表、插入/删除的 id；双写期间的 id
另记在 `mirrored_ins/mirrored_dels`。这满足"提交记录解释整个事务"。

### 双向引用校验

- **数据 → 记录**（`Auditor._check_reverse`）：任何物理存在的行都必须有对应
  插入记录：`birth = b` 的行必须出现在 seq=b 的记录的 `ins`（或 `mirrored_ins`）
  中；任何非空 `death` 必须出现在某条记录的 `dels`/`mirrored_dels`。绕过引擎
  直接写入的行会被报为 `unexplained-row`。cutover 搬迁不产生新记录，版本戳
  仍指向最初的插入记录，因此不会误报。
- **记录 → 数据**（`Auditor._check_record`）：审计器逐条提交检查每个声称插入的
  id 确实存在且 `birth == seq`；声称删除的 id `death == seq`；镜像 id 在 hot
  表同样 `birth == seq`。cutover 记录检查 shared 已清空、hot 行数 == `moved`。
- **路由一致性**：重放记录的 `place` 得到的 placement 必须与 `_catalog` 一致；
  `hot` 租户的 `table_name` 必须物理存在。
- `tests/test_audit.py` 故意破坏数据/目录/插入绕过记录，验证每种破坏都会被报出。

### 历史读取

历史读取**不依赖租户当时所在的表**：版本戳随搬迁原样保留，cutover 会把该租户
**全部版本（含墓碑）**复制到 hot 表并删除 shared 副本。因此任意 seq 的可见集
都能从"租户当前表"算出：

```sql
SELECT id, value FROM <current_table>
 WHERE tenant=? AND birth<=? AND (death IS NULL OR death>?)
```

`Auditor.history` 走独立只读连接（`PRAGMA query_only=ON`），与写路径分开。

### 拆表协议

1. `split_start`：建 hot 表，`watermark = MAX(id)`，标记 pending；
   `copying`（dual）或 `frozen`（freeze）。
2. `copy_batch`：按 id 区间复制 `(id <= watermark)` 的所有版本，
   一段一个短提交，`_copyprog` 在**同一提交**内推进游标。
   dual 模式用 `INSERT OR REPLACE` 吸收镜像期间产生的同 id 行/删戳。
3. `split_cutover`：**单个提交**内把 hot 对齐全量 shared 镜像、校验版本相等、
   删除 shared 行、翻转目录、写 `place` 记录。校验失败则拒绝 cutover。
4. `resume_split`：崩溃后依据 `_catalog` + `_copyprog` 从断点继续。

### 长事务同时提交

- 写事务都 `BEGIN IMMEDIATE`，因此彼此串行；长写事务与 cutover 不并发。
- 危险形态是**延迟读事务**：先读 shared 建立快照，cutover 提交后再升级写。
  引擎在 `ReadTxn` 中用表归属判断 + 捕获 517/5，抛 `StaleSnapshot`。调用方
  用新快照重试。`tests/test_core.py::test_stale_snapshot_is_detected_not_silently_written`
  验证此处。

## 崩溃复现

`tests/test_crash.py`：子进程跑真实拆表，在指定批次调用 `os._exit(66)`（不
rollback、不清理）。父进程新开引擎断言：

- placement 仍是 shared、租户 100 行全部可读、其他租户不受影响；
- `resume_split` 完成搬运且不丢不重；
- 审计通过。
- 另覆盖：`split_start` 后立即崩溃、崩溃后继续写入再恢复、freeze 模式崩溃恢复。

## 基准：双写 vs 冻结

`bench/compare.py`（2 万行租户、20 批、每批 10ms 人为延时以模拟大表搬运；
并发写线程持续写目标租户与其他租户）。3 轮中位数（原始数据
`docs/results/compare.json`）：

| 指标 | dual（双写） | freeze（冻结） |
|---|---|---|
| 搬运行数 | 20,611 | 20,000 |
| 复制窗口 | 0.335 s | 0.260 s |
| cutover | 122 ms | 127 ms |
| 目标租户并发写 | 611 行 | 0 行 |
| 物理行写（目标租户） | 1,222 行 | 0 |
| 额外物理写 | +100% | 0% |
| 写入被拒次数 | 0 | 247 |
| 停顿 p50 / p99 / max | 0.062 / 9.0 / 16.8 ms | 0.005 / 0.083 / 4.0 ms |
| 停顿总时长 | 193 ms | 6.2 ms |
| 历史读 p50 / p99 | 9.4 / 13.0 ms | 9.3 / 12.4 ms |

注意：并发写计数与停顿分位数受写线程与 copy 批次的随机交错影响，单次运行
有波动（早期一次 3 轮运行中得到 dual p99 14.5ms、freeze cutover 338ms）。
定性结论稳定：dual 无拒写但物理写量翻倍；freeze 零额外写量但每次写都被拒。

读法：

- **写量**：dual 把拆分窗口内的每次写都复制一份（+100% 物理写）；freeze 为零，
  但代价是被拒的写必须重试（247 次）。
- **停顿**：freeze 单次停顿极短（被拒立即返回），但**每次写都失败**；dual
  不拒绝，但为给 copy 批次让路，p99 出现数毫秒到十余毫秒的锁等待——这是单
  写者 SQLite 的固有代价。若要求严格低延迟，应让 copy 批次更小、更让路。
- **历史查找**：两种策略相同（~9–13ms，扫描该租户全部版本），随 seq 不变；
  `bench/history.py` 另测：3 万行租户历史全扫描约 12–13ms，只计数版本约
  2.3ms，路由点读约 0.009ms。

数据库层对比（`bench/` 外的直接测量）：跨两库提交、同步 FULL 时，WAL 约
71 txn/s，回滚日志约 27 txn/s（super-journal 串行化与 fsync 开销）；异步
`normal` 下 WAL 可达数万 txn/s。这是选择 WAL + 单文件多表的性能理由。

## 局限与未做

- 单文件仍是单写者：写入吞吐受串行化限制（并发测试里 6 线程各自重试成功）。
- 历史全量扫描 O(租户版本数)；超大租户的历史点读需要加"按 birth/death
  区间索引"的物化或分片，未在此实现。
- dual 模式下 copy 与写共享写锁，p99 停顿受批次大小影响，未做自适应调参。
- 未实现真正的异步/多进程调度器；"长事务"用同进程双连接 + 线程模拟。

## 运行

```
python3 -m pytest tests/ -q
python3 bench/compare.py        # 双写 vs 冻结
python3 bench/history.py        # 历史读取开销
```
