# split-lab — 本地表拆分的路由、校验与历史读取实验

把高用量租户从共享表拆到独立表，同时保证：

- 拆表期间，一个事务可以同时写待拆租户与留在共享表的租户；
- 每次提交都能被其**提交记录完整解释**（独立读路径逐条校验）；
- 任意历史时刻的读取在搬迁前后一致；
- 归档发布到一半时进程退出可恢复；
- 长事务与搬运同时提交时可检测、不静默出错。

完整设计与取舍见 [`docs/DESIGN.md`](docs/DESIGN.md)，基准原始数据见
[`docs/results/`](docs/results)。

## 快速开始

```bash
python3 -m pytest tests/ -q      # 33 个测试，含 SIGKILL 崩溃注入
python3 bench/compare.py         # 双写 vs 冻结：写量/停顿/历史开销
python3 bench/history.py         # 历史读取开销
```

需要一个 Python 3.11+（标准库 `sqlite3` 即可，无第三方运行时依赖；测试用 pytest）。

## 架构要点

- **单文件多表**：`shared` + 每个已拆租户一张 `hot_*` 表 + `_commit` 日志。
  选择依据是可执行实验：单文件多表事务在 SIGKILL 下原子；WAL 跨文件多库事务
  会部分提交。
- **版本化行**：`birth`/`death` 记录生死提交序号；搬迁原样复制，历史读取用
  `birth<=seq AND (death IS NULL OR death>seq)`。
- **提交记录即解释**：记录与数据同一事务写入，逐租户列出物理表、增删 id、
  dual 镜像 id、cutover 搬运行数。
- **路由缓存可被审计**：`_catalog` 是缓存，权威 placement 由记录重放得出，
  审计器校验二者一致。
- **两种搬运策略**：`dual` 无停顿、写量翻倍；`freeze` 零额外写量、短时拒写。

## 目录

```
split/    store.py records.py engine.py audit.py
tests/    semantics / core / crash / audit / history / concurrency
bench/    compare.py history.py
docs/     DESIGN.md results/
```
