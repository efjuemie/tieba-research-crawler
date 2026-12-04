# 网页补采 P0 二次修复验证报告

## 结论

P0-3 的本地计划缓存退化修复 A 与 P0-2 的唯一 B1 候选均已完成隔离克隆上的独立 30 对验证（A_ACCEPTED / B_ACCEPTED 局部 PASS）。B1 相对 A-only 的完整领取 p50/p95 分别下降 37.6%/33.4%，但 candidate p95 仍为 2.25 秒，高于 1 秒整体目标，因此整体结果是 PARTIAL。B1 参数默认关闭，只在隔离克隆验证，未接入运行中的爬虫，也未对生产库执行 DDL 或业务写入。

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
    & 'C:\Users\efjuemie\Documents\ChatGPT\tieba-data-mining\.venv\Scripts\python.exe' -B scripts/probe_p0_gate_b1_screen.py
    & 'C:\Users\efjuemie\Documents\ChatGPT\tieba-data-mining\.venv\Scripts\python.exe' -B -m pytest tests/test_web_leasing_exhaustion_postgres.py::test_pg_ip_only_guards_preserve_predicate_and_six_tier_order -q -rs

目标身份在连接前后均校验为本机 55432 隔离实例、固定 clone database 与专用 data directory。该脚本不创建索引或写入 public 业务状态；每次 lease 调用由外层事务回滚。

测试记录：

- pytest tests/test_web_leasing_exhaustion_postgres.py -q -p no:cacheprovider：1 passed。
- pytest tests/test_web_leasing_benchmark.py -q -p no:cacheprovider：15 passed。
- SQLite 早退/默认关闭路径定向测试：1 passed。
- ruff check scripts/benchmark_web_leasing.py scripts/probe_p0_gate_a4.py：通过。
- 本轮 A2 与 B1 隔离 PG 定向测试：2 passed；SQLite exhausted-scope/default-off 定向测试：1 passed。
- 本轮 Ruff 覆盖 benchmark、A/B probes、clone-index 脚本、tasks.py 与 PG fixture：通过。

## P0-2 B0：实际计划与候选分布

B0 在已接受 A 的 indexed clone、A flag 开启、limit 1 和原慢组合参数下运行。7 次完整调用预热后，在同一个 backend PID 16568 上捕获并解释本次真实调用触发的三个 tier prepared SELECT：recent_comment、recent_regular、recent_ip_only。三个计划的 prepared counters 都为 generic=2/custom=5，计划缓存模式为 auto。没有改 limit、task_keys 或业务数据，也没有创建索引。

数据库 TimeZone 为 Asia/Shanghai，thread.create_time 的实际列类型为 timestamp without time zone；实际公共语句绑定的 cutoff 是 2021-01-01 00:00:00+08，PostgreSQL 参数类型为 timestamp with time zone。单次聚合按这个真实绑定及会话时区转换 thread 日期。eligible 分布：

| 类别 | old | recent | missing thread | null create_time |
| --- | ---: | ---: | ---: | ---: |
| comment | 254,810 | 0 | 0 | 0 |
| regular | 340,021 | 0 | 0 | 0 |
| ip_only | 5,140 | 41,177 | 0 | 0 |

三层计划的 task access 都选择 run_id 单列索引，target_type/状态/attempts 仍在 Filter 中。recent_comment 读取 73,401 shared blocks 并过滤掉 693,116 行；recent_regular 读取 73,568 blocks、过滤 607,905 行；recent_ip_only 读取 73,699 blocks、过滤 901,609 行。ip_only 还对 46,317 个 thread key 做 nested-loop primary-key probe，并发生 14,792 KB external merge sort（temp read 399、write 1,853 blocks）。完整脱敏结构和实际 prepared plan 字段见 [B0 JSON](../evidence/web-leasing-p0-gate-b0-20261204.json)。

B0 是结构诊断，不是候选索引的性能结果；其发现支持后续只试一个窄 IP-only 索引。

## P0-2 B1：IP-only 索引短筛

只在两个专用 `127.0.0.1:55432` 克隆中建索引：baseline clone 添加已接受的 A 耗尽索引，candidate clone 保留 A 并添加 `ix_rwt_ip_only_lease_p0`。两项索引均经 catalog 核实 `valid=true, ready=true`；B1 索引大小 10,207,232 bytes。创建 DDL 的 SQL hash、索引定义与数据库身份记录见 [B1 clone index JSON](../evidence/web-leasing-p0-gate-b1-indexes-20261204.json)。参考 SQL 单独放在 [可选索引 SQL](../../../scripts/sql/web_lease_p0r_indexes.sql)，包含 `CONCURRENTLY`、5 秒 `lock_timeout`、30 分钟 `statement_timeout`、独立 preflight/验证与精确 rollback 注释；该文件未在生产执行，也没有改 migration/startup。

B1 只在显式 `use_ip_only_index_guard=True` 时启用；默认 `False` 保持原 SQL。标准 live/drain 调用没有传这个参数，当前没有现有 CLI 或配置项可直接开启；未来部署需要另行授权最小调用接线。此参数只在 PostgreSQL、soft cutoff、无 hard cutoff、comments 优先、`newest_first=False`、`task_keys=None` 时生效，且只给第三层 recent/old IP-only SELECT 增加由原资格和成员判断蕴含的固定 status、target type、IP-only 条件。旧 eligibility、era `EXISTS`、完整排序、LIMIT、锁与后续写入均不变。PG fixture 实测了 SQL NULL（三值仍为 NULL）、JSON null、空数组、空格、混合字段数组和 comment 类型；并用真实 lease 验证 6 层返回顺序、IP 层 attempts/priority 排序、缺失 thread 按 recent、多版本旧/新 thread 按 old 归层。该 fixture `1 passed`，见 `tests/test_web_leasing_exhaustion_postgres.py::test_pg_ip_only_guards_preserve_predicate_and_six_tier_order`。

同一固定 run、now、soft cutoff、comments 优先、无 hard cutoff、`newest_first=False`、`task_keys=None`、limit 1 的真实暖 prepared plan 显示：未加 B1 索引时 recent_ip_only 从 run_id 索引读取约 947,926 行，过滤 901,609 行，读取 73,699 shared blocks 并 external merge 排序 14,792 KB；B1 候选实际命中 `ix_rwt_ip_only_lease_p0`，读取 5,141 个 IP-only task 行、无 Sort，root reads 为 4,385 blocks。PG `plan_cache_mode=auto` 自然选择该 tier 的 custom plan（generic=0/custom=7），没有强制 generic/custom 来造计划。细节见 [B0 baseline plan](../evidence/web-leasing-p0-gate-b0-20261204.json)、[B1 prepared plan](../evidence/web-leasing-p0-gate-b1-plan-20261204.json) 和 [B1 index JSON](../evidence/web-leasing-p0-gate-b1-indexes-20261204.json)。

B1 的 5 对交错预筛在两臂各 6 次预热后执行；baseline 为 A-on、B guard off、无 B1 索引，candidate 为 A-on、B guard on、带 B1 索引。每臂 backend PID 固定，A 的 3 条控制 SQL 均计入 effective/total 时间。5/5 对的 selected-key hash 与事务内 task/attempt 业务 hash 相同，10/10 outer rollback exact。预筛 p50/p95 完整领取为 2697.357/3134.704 ms → 1691.580/1947.700 ms；原始证据见 [B1 screen JSON](../evidence/web-leasing-p0-gate-b1-screen-20261204.json)。

按预先批准的局部门槛，随后进行了独立 30 对 B 正式验证；不重跑已接受的 A，也不把 A 与 B 不同窗口的收益相乘。两臂均启用 A，唯一差异是 baseline 关闭 B guard 且无 B1 索引，candidate 开启 B guard 且有 B1 索引。各臂 6 次预热，主 backend PID 固定；30/30 对 selected-key hash、事务内完整 task/attempt 业务 hash 一致，60/60 outer rollback 精确，控制 SQL 都为每次调用 3 条。逐样本数据见 [B1 30 对 JSON](../evidence/web-leasing-p0-gate-b1-30pairs-20261204.json)。

原始 B30 JSON 未在运行时写入源码 fingerprint。为追踪复现，测量使用的脚本与核心文件在测后核对且至今未变；当前 SHA-256 为 `probe_p0_gate_b1_screen.py=63f634d8bc861fc9eff0feece2abfc3d9510cc0bd81cb81435bebb1e6c7abe9d`、`benchmark_web_leasing.py=de208fd9010957f3996f4b780c0d1a9497ad8ce824642462e6e533c7523f7d96`、`tasks.py=554eabd4cd6268360061fc98fac6897eda413f5d146948fad651ca119c8958e9`。该代码基于工作树 HEAD `e11651278c70eb8f68b239aa96c4b7bdd758ea0e` 加未提交 B1 变更，之后仅报告/README 有改动。

| 指标（毫秒） | baseline p50 / p95 | B1 candidate p50 / p95 | p50 改善 |
| --- | ---: | ---: | ---: |
| 完整领取 `lease_total_ms` | 2818.871 / 3382.585 | 1760.300 / 2251.418 | 37.6% |
| 候选层总计 `candidate_ms` | 2801.366 / 3343.392 | 1750.819 / 2240.010 | 37.5% |
| A 耗尽有效阶段 `exhaustion_effective_ms` | 12.643 / 36.648 | 4.438 / 8.472 | 64.9% |

B1 的局部 30 对验证通过，整体目标仍未达成，因为候选完整领取 p95 为 2.25 秒。数据只代表该固定 run/now、克隆快照与测量环境，不代表冷缓存或生产负载表现，也不构成生产切换批准。

## 限制与后续

本报告确认 P0-3R/A 与 P0-2/B1 的局部改动分别通过隔离克隆 30 对验证；live/drain worker 未接通任何 opt-in，也未触碰正式环境。完整领取候选 p95 仍高于 1 秒，整体目标结果为 PARTIAL；生产切换需另行授权。
