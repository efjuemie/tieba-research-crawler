# 网页补采 P0 短期验证记录

## 范围与状态

本轮只覆盖 worker 阶段计时（P0-1）、慢组合领取查询的候选形态筛选（P0-2）和耗尽收尾查询索引筛选（P0-3）。验证使用隔离 PostgreSQL clone，不对生产库执行写入、DDL、候选锁查询或 `EXPLAIN ANALYZE`；未切换或重启任何生产 worker。

本轮结果为 **PARTIAL**：仅 P0-1 计时诊断完成；P0-2 与 P0-3 性能门槛均未通过，没有已验证提速。实验入口和未获益的SQL状态常量化已从最终核心代码移除。P0-3 generic计划未选择候选索引的具体原因未解决，不交付索引或领取查询优化。

## P0-1：worker 计时

`WEB worker timing` INFO 汇总包含候选领取、耗尽收尾、预检、provider collect、reconcile/fail、重试等待与周期状态。采样仅存内存最近 256 个周期，每分钟或 worker 退出时汇总；计时不增加 SQL，不输出 run/task 标识。未执行的阶段以 `not_run` 和 `null` 表示。`lease_total` 包含领取/耗尽查询及事务退出；`process` 与 `work_cycle` 包含其他阶段，不能相加解释为总耗时。

已验证成功、可重试失败、预检跳过、部分完成后重新入队、空队列、live worker 嵌套 drain、取消传播、计时日志失败保护、固定缓冲上限和无额外 SQL。命令与结果：

```text
pytest -q tests/test_web_reconcile.py -k "web_worker_timing or live_web_worker_records_live_cycle"
11 passed, 56 deselected

pytest -q tests/test_web_reconcile.py tests/test_web_tasks.py tests/test_drain_pending.py
121 passed, 1 warning
```

A 的旧六层 SQLite/PG 差分用例都在临时 checkpoint `06cdd3c9e9a5a9e0d159ce962a48b19cebbce600` 运行通过；为避免失败候选留在最终核心/测试路径，实验 callable 与这些候选用例已从最终树删除。A 的选择器SQL与 `EXPLAIN` 可从该checkpoint复现。基准窗口结束后，在 `tieba_p0_lease_test` 随机 schema 中运行了两项 PostgreSQL 测试；该 `2 passed` 结果属于历史A实验 checkpoint：

```text
TIEBA_P0_LEASE_TEST_DATABASE_URL=postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_p0_lease_test \
  pytest -q tests/test_web_leasing_postgres.py tests/test_web_leasing_exhaustion_postgres.py
2 passed, 1 warning
```

移除未获益的静态状态条件后，最终树再次运行正向耗尽测试：

```text
TIEBA_P0_LEASE_TEST_DATABASE_URL=postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_p0_lease_test \
  pytest tests/test_web_leasing_exhaustion_postgres.py -q -rs
1 passed, 1 warning
```

测试先核验 asyncpg driver、数据库名/端口、search_path 和源 schema 的两个 `tid NOT NULL` 约束，再仅在随机 schema 建表/写少量行。A 的六层完整事务差分通过，候选用例可在上述checkpoint复现。耗尽正向夹具覆盖 `attempts=max/max-1/max+1`、三种活动状态的空/到期/未来租约、其他状态、task_keys 子集、旧错误类型保留与空值默认；同样本在无索引与部分索引下的任务字段快照一致，attempt 表未新增行，最后只删除该测试随机 schema。静态三状态表达式候选已用 [`web-leasing-p0-gate-c-static-status.patch`](superpowers/evidence/web-leasing-p0-gate-c-static-status.patch) 留存为可重放diff；`git apply --check` 验证补丁可应用，候选失败后最终树恢复到原绑定谓词。最终树保留耗尽正向夹具 `tests/test_web_leasing_exhaustion_postgres.py`，它验证原绑定状态路径。

## P0-2：慢组合领取查询

筛选条件为 PostgreSQL、软 cutoff、无 hard cutoff、comments 优先、`newest_first=False`、`task_keys=None`、完整队列及 `limit=1`。5 组交错样本固定 `now=2026-12-04T01:02:23.364939+08:00`，位于隔离 clone `tieba_p0_lease_test`（PostgreSQL 18.7）。每个 baseline/candidate pair 的选择键一致，样本内写入回滚后触及行精确匹配；run 计数前后保持一致。

| 指标 | 原 correlated EXISTS | A：`tid IN (SELECT old tid)` | A 相对变化 |
| --- | ---: | ---: | ---: |
| 完整领取事务 p50 | 3491.383 ms | 3327.559 ms | 降低 4.7% |
| 完整领取事务 p95 | 4029.043 ms | 3468.339 ms | 降低 13.9% |
| 候选查询 p50 | 3171.463 ms | 2726.311 ms | 降低 14.0% |
| 耗尽收尾查询 p50 | 159.787 ms | 578.472 ms | 增加 262% |

A 未达到约 20% 的筛选门槛，不进入 30 对完整基准，也未达到整体性能目标。真实计划显示 A 每层只扫描一次 thread；剩余 task 过滤没有证据表明半连接/反连接能建立新的选择性访问路径，因此 B 未测试（不是 B 实测失败）。详细原始样本、回滚哈希与计划见 [`web-leasing-p0-gate-b-a5-20261204.json`](superpowers/evidence/web-leasing-p0-gate-b-a5-20261204.json) 和 [`web-leasing-p0-gate-b-explain-20261204.json`](superpowers/evidence/web-leasing-p0-gate-b-explain-20261204.json)。

## P0-3：耗尽收尾索引

无索引基线为 5 次完整领取事务回放，`now`、run 和 `limit=1` 同 P0-2；p50/p95 为 3317.989/3402.273 ms，耗尽收尾查询 p50/p95 为 141.848/154.145 ms，耗尽行数为 0。索引候选 `ix_rwt_exhausted_sweep_p0 (run_id, lease_until) WHERE attempts >= max_attempts AND status IN ('pending_web', 'failed_retryable', 'running')` 在隔离 clone 有效且 ready，custom `EXPLAIN` 计划显示使用该索引；首轮带索引筛选 5 样本的耗尽查询 p50/p95 为 552.538/700.226 ms，完整领取事务 p50 为 2991.521 ms。

随后在同一 asyncpg backend 完成 6 次正常预热，并执行真实 `EXPLAIN EXECUTE`：绑定状态版本的 `plan_cache_mode=auto` generic plan 只使用旧 run_id 索引，状态为三个绑定参数，在 947,926 行上过滤，读 73,023 个 shared blocks，耗时 566.285 ms。为确认索引是否可用，曾在同一基线工作树临时把固定状态改为静态 `literal_column`；实际捕获SQL只有 run/time 两个参数，generic plan 的状态数组成为常量，但仍只使用旧 run_id 索引。最终两库以静态状态实验代码做5对同代码屏测，耗尽查询 p50/p95 从 617.962/747.562 ms 到 541.655/585.346 ms，仅降低 12.35%，仍高于 50 ms 门槛；generic plan没有使用候选索引，因此不能把这点变化归因于索引。完整领取p50/p95为 3235.337/3585.037 ms 对 3000.599/3188.093 ms，数据前后精确回滚、计数和选择键一致。Gate C FAIL；不做30对，不交付索引；generic计划未选索引的确切原因 `NOT_RESOLVED`。静态状态试验已从最终核心撤回；重放差分见上面的patch。same-backend计划、源与真实SQL核验见 [`web-leasing-p0-gate-c-dispatch-proof-20261204.json`](superpowers/evidence/web-leasing-p0-gate-c-dispatch-proof-20261204.json) 和 [`web-leasing-p0-gate-c-same-connection-plan-20261204.json`](superpowers/evidence/web-leasing-p0-gate-c-same-connection-plan-20261204.json)，最终5对样本见 [`web-leasing-p0-gate-c-static-status-screen-20261204.json`](superpowers/evidence/web-leasing-p0-gate-c-static-status-screen-20261204.json)。

本轮不将该索引加入应用默认迁移或启动代码，不对生产执行 DDL，也不交付可直接运行的生产索引脚本。

## 其他边界

- 本地已知一个 `test_main_research_drain.py::test_user_stop_stops_api_and_web_without_draining_all_queued_web_work` 失败；在基线 `511fc1c` 的独立 worktree 以同样的 `FakeDataStore.async_sessionmaker=object()` / `prune_stale_web_tasks` TypeError 复现。本轮没有修改该无关问题。
- 本轮未测真实生产 worker 延迟、数据库 CPU/IO 变化、cold-cache 行为或 durable commit 成本；隔离 clone 的回滚样本不能替代这些指标。
- P0-2、P0-3 均未证明满足性能目标；没有生产切换、索引迁移或worker重启。
