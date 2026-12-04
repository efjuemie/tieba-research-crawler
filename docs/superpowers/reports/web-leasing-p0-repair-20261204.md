# 网页补采 P0 二次修复验证报告

## 结论

P0-3 的本地计划缓存退化修复 A 已通过隔离克隆上的正式 30 对交错验证（A_ACCEPTED / P03R 局部 PASS）。这不是整体任务 PASS：P0-2 尚未完成，候选只在克隆中验证，默认关闭，未切换运行中的爬虫，也未对生产库执行 DDL 或业务写入。

开发基于 949fa6c96ec86c1786663d4aec9f128dc6bf01be，位于独立工作树分支 codex/web-lease-p0-plan-fix-reuse。原工作树 main、生产配置与生产 PostgreSQL 均未修改。

## P0-1：观测

保留 bounded worker-local timing。阶段与事件统计只保留固定类别和最近 256 个周期，按分钟或 worker 结束时汇总，不逐任务输出身份信息，也不为计时额外查询数据库。lease_total 包含候选/耗尽查询和事务退出时间；重叠阶段不得相加。

## P0-3R / A0：确认计划退化

使用既有隔离快照，在同一 asyncpg backend、同一原始参数化耗尽 SQL 上比较 plan_cache_mode=auto 与调用期间的 force_custom_plan。原 SQL 指纹为 04a01ce6713e6c66b21710595618c5c0，参数数为 5。auto 模式前 5 次使用 custom plan，第 6 次开始转 generic plan；该 generic plan没有使用候选的耗尽索引。force-custom 的 10 次调用持续使用候选索引。A0 原始证据见 [A0 JSON](../evidence/web-leasing-p0-gate-a0-probe-20261204.json)。

## A1/A2：局部、默认关闭的修复与生命周期验证

公共函数新增 kw-only force_exhaustion_custom_plan=False。只有显式开启且方言为 PostgreSQL 时，才在原耗尽 SELECT 周围执行必要 flush、读取并校验当前计划模式、SET LOCAL force_custom_plan、执行原绑定查询、并在成功后恢复真实原值。默认关闭与 SQLite 不发送计划控制 SQL；异常和取消继续交由原事务上下文回滚，不在失败事务中执行恢复语句。live/drain worker 没有传入该参数。

独立 PG fixture 验证了默认关闭零控制 SQL、启用成功后恢复原模式、SQL 错误/取消/恢复语句失败时 savepoint 与外层事务回滚、同 backend 释放后重新取连接仍恢复 auto，以及刚到达最大尝试数的未来 lease 保留为 running。ResearchWebEnrichmentAttempt 实际没有 token/owner 列；测试按 (task_key, lease_generation) 精确关联唯一 running attempt，并验证 task token/owner 对应返回 lease 与本次 worker。

## A3 屏幕与 A4 正式验证

比较同一固定快照的两个隔离克隆：

- baseline：原索引、默认关闭。
- candidate：克隆中已有且 valid/ready 的 ix_rwt_exhausted_sweep_p0，显式开启局部计划模式参数。
- 固定 run、now=2026-12-04T01:02:23.364939+08:00、2021 年 soft cutoff、comments 优先、无 hard cutoff、newest_first=False、task_keys=None、limit 1。
- 每臂 6 次交错预热；A4 两臂各 30 个交错样本，全程固定 backend PID。候选每个调用 3 条控制 SQL，baseline 为 0 条。
- exhaustion_effective_ms 来自 P0-1 timer，覆盖该耗尽阶段的 flush、模式读取/设置、SELECT、模式恢复与清理；exhaustion_query_ms 单独表示目标 SELECT。lease_total_ms 覆盖完整公开领取调用及其事务退出。
- 两臂每对所选 key 集合一致，事务内 task/attempt 完整列状态 hash 一致；只把候选 task 的随机 lease_token 和 lease_owner 规范化。每个 task 的 token/owner 先与返回 lease/worker 校验；attempt 全部实际字段保留在 hash 中。两臂行计数匹配，60 次外层 rollback 均精确。

A4 30 对结果（毫秒）：

| 指标 | baseline p50 / p95 | candidate p50 / p95 |
| --- | ---: | ---: |
| 完整领取 lease_total_ms | 3098.691 / 3702.002 | 2494.422 / 3004.132 |
| 有效耗尽阶段 exhaustion_effective_ms | 576.750 / 612.595 | 11.882 / 15.074 |
| 耗尽 SELECT exhaustion_query_ms | 564.500 / 600.368 | 0.458 / 0.557 |

候选计划控制 SQL 成本 p50/p95 为 0.602/0.700 ms。完整领取 p50/p95 分别降低约 19.5%/18.8%；有效耗尽阶段降低约 97.9%/97.5%。实际 A4 测量通过 scripts/probe_p0_gate_a3.py 启动；测量结束后将该 30 对脚本改名为 scripts/probe_p0_gate_a4.py，内容未变，后者是当前复现入口。原始 60 样本、预热、连接身份、计划模式恢复、等价性和 rollback 证据见 [A4 JSON](../evidence/web-leasing-p0-gate-a4-30pairs-20261204.json)。五对预筛见 [A3 JSON](../evidence/web-leasing-p0-gate-a3-screen-20261204.json)。

## 复现命令

使用隔离工作树自带的项目环境，并只把专用 P0 克隆 URL/PGDATA 传给子进程：

    $env:PYTHONDONTWRITEBYTECODE = '1'
    $env:PYTHONPATH = (Get-Location).Path
    $env:TIEBA_P0_LEASE_TEST_DATABASE_URL = 'postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_p0_lease_test'
    $env:TIEBA_P0_LEASE_TEST_PGDATA = 'C:\Users\efjuemie\.codex\worktrees\web-lease-p0-short-term\data\pgdata'
    & 'C:\Users\efjuemie\Documents\ChatGPT\tieba-data-mining\.venv\Scripts\python.exe' -B scripts/probe_p0_gate_a4.py

目标身份在连接前后均校验为本机 55432 隔离实例、固定 clone database 与专用 data directory。该脚本不创建索引或写入 public 业务状态；每次 lease 调用由外层事务回滚。

测试记录：

- pytest tests/test_web_leasing_exhaustion_postgres.py -q -p no:cacheprovider：1 passed。
- pytest tests/test_web_leasing_benchmark.py -q -p no:cacheprovider：15 passed。
- SQLite 早退/默认关闭路径定向测试：1 passed。
- ruff check scripts/benchmark_web_leasing.py scripts/probe_p0_gate_a4.py：通过。

## 限制与后续

本报告只确认 P0-3R/A 局部修复在克隆中的结果。尚未在 live/drain worker 接通 opt-in，也未触碰正式环境。候选收益主要来自耗尽清理阶段；完整领取仍约 2.5 秒。P0-2 后续只能按新执行计划的真实 prepared plan/访问证据推进，不能把本地 A 结果当作部署批准。
