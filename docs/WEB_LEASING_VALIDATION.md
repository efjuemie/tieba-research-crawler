# 网页补采任务租赁验证记录

**状态：** 隔离副本验证；未进行生产切换。此记录按 Asia/Hong_Kong 时间整理，任务于 2026-12-02 开始并延续至 2026-12-03。

## 范围与副本

- 工作区初始 HEAD：`511fc1cab58e76a1f63312ccb48f7f12eb4cf860`。契约测试单独提交为 `8cdc17e`；本报告、实验实现与原始 evidence 交付在 `codex/web-task-leasing-evaluation` 分支。
- Python：3.12.14；本地源库和隔离库均为 PostgreSQL 18.7。
- 源库 `tieba_data` 仅用于只读盘点及一致性 `pg_dump`。未停止生产爬虫，没有生产数据库写入或代码切换。
- 完整 custom-format 快照：`.local/postgresql/lease-snapshot-20261202.dump`，1,605,568,487 bytes；TOC 校验列出 135 个条目。该快照恢复到 `127.0.0.1:55432/tieba_data_lease_test`，测试连接使用独立 schema，并在每项测试中核对 `current_database()`、固定 `search_path` 和 PostgreSQL 版本。
- 早期源库只读盘点记录数据库大小 14,798,411,455 bytes、925,875 条 web task 和 266,647 条 attempt；这是 dump 之前的盘点时间点。完整快照恢复后，两个 clone 的逐表manifest一致，实际各有 925,984 条 task、266,665 条 attempt；相差的109条 task/18条 attempt来自源库继续运行期间盘点与快照时间不同。benchmark clone `pg_database_size=13,288,945,343` bytes，audit clone 为 13,244,012,223 bytes；逻辑恢复后的大小不等价于源库物理大小。run `43f340ad-66c4-493f-91c7-fc5612b5b93f` 含 884,968 条 task。
- 基准和 EXPLAIN artifact 固定 `now=2026-12-02T16:11:59.740719+00:00`、软年代 cutoff=`2021-01-01T00:00:00+08:00`、评论优先、不启用 `newest_first`。基准 URL 只由环境变量提供，不写入输出或报告。

## 实现与正确性验证

正式模块 `src/research/web_fallback/tasks.py` 已恢复到基线 `511fc1c`，没有本轮 selector、dispatch 或索引迁移。`scripts/web_leasing_experiment.py` 单独保留完整事务实验函数，仅供隔离 PG 基准和测试使用；每次调用校验 SQLAlchemy driver、`_lease_test` 库名及 `current_database()`，但它不是运行时 API。性能矩阵采集后为这个实验函数补上库名身份读取；本地原始样本不包含这条安全核验 SELECT。

真实 PostgreSQL 命令：

```powershell
$env:TIEBA_LEASE_TEST_DATABASE_URL = 'postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_data_lease_test'
.\.venv\Scripts\python.exe -m pytest tests/test_web_leasing_postgres.py -q -rs
Remove-Item Env:TIEBA_LEASE_TEST_DATABASE_URL
```

最终隔离 PostgreSQL 命令：

```powershell
$env:TIEBA_LEASE_TEST_DATABASE_URL = 'postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_data_lease_test'
.\.venv\Scripts\python.exe -m pytest tests/test_web_leasing_postgres.py tests/test_web_task_query_parameters.py -q -rs
Remove-Item Env:TIEBA_LEASE_TEST_DATABASE_URL
```

结果为 `15 passed, 1 warning in 10.34s`；其中 13 个 PG 用例均实际运行，无 PG 用例 skip，另外 2 个是 PostgreSQL 方言编译测试。覆盖实际实验 helper 与 legacy tier WHERE 的 SQL 三值 JSON 成员、固定 seed 队列顺序差分、批量与逐次领取、两个完整实验事务 worker `limit=2` 跨连接独立提交、`SKIP LOCKED` 同层/后层行为、候选锁后 ORM reload 前故障、flush 与 `Task.cancel()` 回滚、过期 lease 续租及旧 token 拒绝、retry/耗尽边界、task key 与 run 状态过滤、scope generation 重入队、手动 resume 可见性，以及取消/scope 变化后的迟到回写保护。真实 commit 在此处验证行为，不计作性能测量。

固定 seed 差分比较了完整领取 key 序列以及每个外部事务回滚后的初始 task 状态；它不是对每种随机队列最终状态逐列做两次已提交事务比较。`thread.create_time` 是复合主键列，真实 PostgreSQL schema 不允许 NULL，因此未伪造基础 thread 的 NULL 日期；“没有 thread 记录”与 cutoff 前、等于及后 1 微秒、多版本一旧一新均已覆盖。没有模拟物理连接断开；取消验证在 flush 后、提交前调用 `Task.cancel()`。

指定本地回归命令最终结果：

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_web_tasks.py tests/test_web_task_query_parameters.py tests/test_web_live.py tests/test_web_reconcile.py tests/test_web_migration.py tests/test_web_cli.py tests/test_web_config.py -q -rs
```

结果：`164 passed, 1 skipped, 1 warning in 11.08s`。唯一 skip 是 `tests/test_web_cli.py:1718`：Windows console 不使用 `add_reader` 清理路径。benchmark CLI 与 manifest 防护测试命令 `pytest tests/test_web_leasing_benchmark.py tests/test_web_leasing_data_manifest.py -q -rs` 得到 `24 passed, 1 warning in 2.33s`（18+6）。Ruff 对改动 Python 文件以 `--ignore PT018` 检查通过；不忽略时仅报告 `tests/test_web_tasks.py:2116, 2120, 2121` 中原有的三个复合断言，本轮保留这些无关代码不动。

## 性能实验

固定门槛由决策审计确认：慢组合完整领取事务的 p50 至少降低 50%、p95 至少降低 30%，且目标 p95 不超过 1 秒；评论非空、全空、老年代和重试场景的 p95 恶化不得超过 10%。

交错基准覆盖 6 个场景、limit=1/8，共 12 组、1,080 个样本（每组 30 组三策略交错样本）。完整慢组合使用 595,400 行队列、不加 task-key 过滤；其余有实际数据的场景最多只抽 8 个真实 task key，用于场景聚焦，不能代表全队列分布。快照中没有真实 unknown-year 候选，unknown-year 每个样本在外层事务中插入一条暂存 run/task 和缺失 thread，再回滚。全矩阵基于已添加的 v2 索引，索引/缓存顺序不是同态交错对照。

rollup 核验：12/12 组 run 计数一致；1,080/1,080 样本 task/attempt 精确 MVCC 快照回滚一致；360/360 策略配对返回相同 task key。首个慢组合 limit=1 组在 `sample_index` 修正前运行，artifact 中该字段有重复值，但 `pair_index`、`order_index`、strategy 均唯一，配对及结果仍可核对。以下是包含候选查询、写入和耗尽收尾的总事务时间 p50/p95；括号为候选 p95 相对原 tiered 路径的变化：

| 场景 | limit | tiered p50 / p95 | priority-keys p50 / p95 (p95 Δ) | preaggregated-old-tids p50 / p95 (p95 Δ) |
| --- | ---: | ---: | ---: | ---: |
| 慢组合，完整队列 | 1 | 3386.5 / 3791.6 ms | 3970.9 / 4918.1 ms (+29.7%) | 4099.7 / 5007.4 ms (+32.1%) |
| 慢组合，完整队列 | 8 | 3285.8 / 3813.7 ms | 3927.4 / 4241.2 ms (+11.2%) | 3936.8 / 4275.2 ms (+12.1%) |
| 评论非空，最多 8 个 key | 1 | 8.5 / 12.9 ms | 5.8 / 8.1 ms (-37.0%) | 14.3 / 22.3 ms (+72.7%) |
| 评论非空，最多 8 个 key | 8 | 8.4 / 14.5 ms | 6.0 / 11.1 ms (-23.6%) | 15.5 / 22.7 ms (+56.8%) |
| 老年代非空，最多 8 个 key | 1 | 7.5 / 10.4 ms | 5.1 / 7.5 ms (-28.2%) | 11.9 / 17.7 ms (+69.9%) |
| 老年代非空，最多 8 个 key | 8 | 12.9 / 19.2 ms | 7.2 / 11.4 ms (-40.5%) | 15.3 / 21.0 ms (+9.3%) |
| 空优先层 key slice | 1 | 12.0 / 16.2 ms | 5.2 / 6.0 ms (-63.2%) | 5.0 / 6.0 ms (-63.2%) |
| 空优先层 key slice | 8 | 10.7 / 17.9 ms | 4.5 / 6.8 ms (-62.0%) | 5.2 / 7.4 ms (-58.8%) |
| 重试主导，最多 8 个 key | 1 | 7.5 / 9.4 ms | 6.4 / 8.4 ms (-10.1%) | 17.4 / 21.5 ms (+129.5%) |
| 重试主导，最多 8 个 key | 8 | 10.6 / 15.0 ms | 7.3 / 11.3 ms (-24.2%) | 15.3 / 25.4 ms (+70.0%) |
| unknown-year 合成单任务 | 1 | 6.2 / 8.3 ms | 6.8 / 8.3 ms (+0.8%) | 7.0 / 9.6 ms (+16.0%) |
| unknown-year 合成单任务 | 8 | 14.2 / 18.9 ms | 7.0 / 9.1 ms (-51.7%) | 7.4 / 10.1 ms (-46.5%) |

固定门槛没有通过：慢组合完整队列 limit=1 时，priority-keys 的 p50/p95 相对 tiered 慢 17.3%/29.7%，preaggregated-old-tids 慢 21.1%/32.1%；limit=8 分别慢 19.5%/11.2% 和 19.8%/12.1%。两种候选均未达到 p50 至少降低 50%、p95 至少降低 30%，且各自 p95 均远高于 1 秒；原 tiered p95 也高于 1 秒。部分聚焦 key slice 的结果更快，但不能外推到完整队列，也不能替代慢组合主门槛。因此生产租赁代码维持基线，未启用本轮候选。

12 组逐项数据见 [matrix rollup](superpowers/evidence/web-leasing-matrix-rollup-20261203.json)、[matrix manifest](superpowers/evidence/web-leasing-matrix-manifest-20261203.json)、[1,080行交错原始样本CSV](superpowers/evidence/web-leasing-matrix-samples-20261203.csv) 和各组原始样本 JSON。CSV 只含计时、计数和键哈希，不含 URL、SQL 或业务正文。所有基准调用把内部事务提交到外部事务的 savepoint，然后外层 rollback；完整事务耗尽查询和写入成本包含在总时间内，但 durable commit 成本未测（`commit_cost_ms` 为 null）。PG 正确性套件另有真实独立 worker commit 与过期 lease 恢复测试，那是行为证据，不是提交延迟基准。矩阵不是 cold-cache 测量；数据库 CPU/I/O、API 入队延迟及生产端到端采集吞吐也未测。

v2 默认排序索引在隔离 clone 上 `CONCURRENTLY` 建成并查到 valid/ready，索引大小 119,054,336 bytes。其前后 tiered 30 样本按时间顺序运行，不是同状态交错对照，报告不把它解释为可归因的收益；该索引未加入迁移。审计 clone 来自完整快照且实际事务 `transaction_read_only=on`；逐表数据保留核对已完成，范围与 SHA-256 见下节 manifest 证据。

## 数据保留与生产状态

每个验证 schema 在测试 teardown 时删除；共享隔离数据库中的业务数据不由 correctness tests 改写。基准调用绑定外层事务和 savepoint，样本后回滚并核验 task/attempt。独立 audit clone 从完整快照恢复，并验证默认及实际事务 `transaction_read_only=on`。基于 repeatable-read read-only 事务，将 audit clone 与带有本轮v2索引的 benchmark clone 的全部21个 `public` 基础表按主键排序后，对全部列作 row JSON SHA-256；两端总计各15,243,739行，21/21表 rowcount 与全列哈希相等，`changed_tables=[]`。证据在 [web-leasing-data-manifest-20261203.json](superpowers/evidence/web-leasing-data-manifest-20261203.json)，文件SHA-256=`C927731633E82CC48AA1B595C5BC78A755F98C8F4E8E062DEC8A91FAB8743ED7`。该manifest不涵盖sequence当前值、large objects或非 `public` schema；结论限于其明确覆盖范围。

证据上传后，清理脚本只对核实为 `127.0.0.1:55432` 且 data directory 为本轮 `lease-test-data-20261202` 的 clone 执行 `pg_ctl stop -m fast -w`；停前无 client backend，只有 PostgreSQL autovacuum worker，停后 `pg_ctl status` 确认 server 已停止。随后只移除该 datadir、`.local/postgresql/lease-snapshot-20261202.dump` 与三份本轮 restore/test 日志。检查结果：端口55432不再接受连接，端口5432仍接受连接；没有向5432发送SQL或进程信号。原有 `.local/postgresql/data`、`data-initial-attempt`、`pgsql`、`postgresql.log` 和 PostgreSQL安装包均保留。清理逻辑在 `scripts/cleanup_web_lease_test_clone.ps1`。

生产爬虫未停止、未重启；未修改生产任务、attempt、observation、scope、checkpoint 或内容表；未执行生产迁移、索引 DDL 或代码切换。06:58 左右的历史性能变化原因仍未知；租赁性能实验也不证明缺失字段已补齐或采集范围完整。
