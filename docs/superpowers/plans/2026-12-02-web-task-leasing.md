# 网页补采任务租赁性能优化 Implementation Plan

> **接手提示：**按本文件逐任务实现、测试和审计，使用复选框追踪完成情况；无需假定安装了额外 superpowers 技能。执行时遵守当时实际适用的 AGENTS.md；本聊天的模型选择不构成未来聊天的额外硬性约束。

**Goal:** 减少网页任务租赁反复扫描空优先层的时间，同时保持既有数据、未来入队任务、身份核验、重试与审计记录完整。

**Architecture:** 先建立旧租赁行为和真实 PostgreSQL 性能基线，再在副本比较“保持旧循环的匹配索引”和“单语句只锁候选 key”两条路径。优先试验无需回填业务数据的窄 key 查询；仅当正确性、真实锁查询及端到端门槛均通过才替换实测慢参数组合，其他路径保留现实现。禁止通过缓存空层、删除历史任务、减少核验或改判终态获得吞吐提升。

**Tech Stack:** Python >=3.12、SQLAlchemy asyncio >=2.0.45、asyncpg >=0.32、PostgreSQL、pytest/pytest-asyncio；保留 SQLite 单元回归。现有浏览器为 Playwright。

**Spec:** 本文件第 1—4 节是此次交接的需求及证据基准。原计划只授权编写方案；本次用户明确扩大授权至隔离副本实现、正确性与真实性能验证、审计报告和分支上传。没有授权生产写入、生产切换或停止爬虫。

## Global Constraints

- 原计划作者当时仅授权生成本 Markdown；本轮用户已扩大到隔离副本验证、报告及 branch push。仍禁止生产写入、切换和停止爬虫；计划中的生产上线步骤仍未授权。
- 接手者可先在隔离副本实现与验证；生产部署和写库须属于接手任务的明确授权范围。不能把“阅读本计划”当作上线授权。
- 工作区：`C:/Users/efjuemie/Documents/ChatGPT/tieba-data-mining`；本机 PowerShell，当前核查 HEAD `511fc1c`。执行前重新核对 HEAD 和未提交变更。
- 不删除、重建、清空或批量重置 task、attempt、observation、scope、checkpoint、run、内容实体；不更改字段缺失判定、身份绑定、覆盖顺序及重试预算。
- 不自动执行 `scripts/migrate_resolved_web_tasks.py`，不把已有 `failed_retryable`/`failed_final` 普遍变成成功或待办。
- 数据库快照用于副本验证与恢复演练；线上回滚以回退程序和可选新增索引为主，不能恢复旧快照覆盖上线后的合法数据。
- 不改变当前运行参数来制造性能提升，尤其不擅加 `--newest-first`、缩小年份范围、降低重试次数、跳过未知年份/IP、增加浏览器并发或提高 rps。
- 不把“attempt 增多”或“状态改成功”当作新增有效数据；所有性能结果必须连同真实补齐字段、身份校验及缺失状态报告。

---

## 1. 已知证据与结论边界

以下来自本轮排查的交接数据，不是接手者重新测得的基准。日期和小时按本机 Asia/Hong_Kong（UTC+8）描述；数据库比较必须统一带时区时间。

| 窗口 | attempts | attempt 间隔 | 净补目标 |
| --- | ---: | ---: | ---: |
| 2026-12-02 05 时 | 1129 | 1.24 秒 | 1128 |
| 2026-12-02 08 时 | 574 | 4.31 秒 | 2 |
| 2026-12-02 21 时 | 396 | 6.71 秒 | 1 |

- 约 55 秒、177 次运行栈采样，其中 143 次位于租赁候选查询。说明应先检查数据库领取路径；不直接等同于准确的 SQL CPU 百分比或单条查询耗时。
- 当前优先年代为 2021 年起，评论优先，实际没有 `--newest-first`。现代 comment 层、现代 thread/post 非纯 IP 层无匹配，第三层纯 IP 可返回任务。旧年相关候选约 19.1 万/34 万，库存数若以未归并基础 thread 的 JOIN 统计会重复，只作量级线索。
- 两空层无锁、窄列回放约 0.62 秒/1.35 秒且实际结果为零；**不能把这两个数字冒充生产 `FOR UPDATE SKIP LOCKED` 查询耗时**。必须在副本复现完整锁查询、参数和索引后再定量归因。
- 06:58 左右变化的直接触发仍未知，不能断言某次改动、内存泄漏或反爬触发了此次退化。
- 同 run 历史存在成功阶段：11/27 16 时 1535、11/28 07 时 1608 个成功终态；11/28 11 时 8088 个 attempt 都是 failed_retryable。这证明阶段差异显著，不能把成功终态自动解释为新增非空字段或完整覆盖。
- 仓库已包含 11/27 缓存/租赁优化、11/28 浏览器恢复、11/30 索引及浏览器回收。只看提交信息不能归因哪些来自 antigravity，亦不能证明运行进程加载了最新代码。

**优先判断：**空优先层重复扫描是可定位的当前成本；净补量骤降还可能涉及目标构成和失败原因。第一轮只优化租赁，不顺手改变浏览器采集策略；如 SQL 已提速但净补量仍低，按字段及失败原因继续分析，不能宣称数据完整性已解决。

## 2. 已核实的文件和入口

行号以 HEAD `511fc1c` 为基准，实施时通过函数名重新定位。

| 文件 | 作用/位置 |
| --- | --- |
| `src/research/web_fallback/tasks.py` | `lease_web_enrichment_tasks` 1246—1474：eligible、年代/类别循环、排序、加锁、attempt 写入和耗尽收尾 |
| `src/research/web_fallback/service.py` | `_lease_one_web_task` 528 起逐 run 领取；live worker 1044 起；`_process_durable_web_lease` 450 起做 preflight/采集/回写 |
| `src/research/web_fallback/reconcile.py` | token、scope、身份与字段证据回写保护；本轮不更改其语义 |
| `src/research/models.py` | `ResearchWebEnrichmentTask` 241 起、attempt 282 起、field observation 297 起 |
| `src/research/migration.py` | `_ensure_web_enrichment_lease_indexes` 37 起，当前四个 PostgreSQL 性能索引 |
| `src/core/initialize.py` | 85—89 在应用启动事务内调用现有索引 helper；不在这里直接加入 CONCURRENTLY |
| `src/core/config.py` | 环境变量优先于仓库根 `config.toml`；配置启动时读取，无热更新 |
| `main.py` | 1289—1317 读取年代/评论优先；1534—1540 组装 worker 参数；1829 起解析恢复等 CLI |
| `tests/test_web_tasks.py` | SQLite `research_db` fixture 165 起、租赁/顺序/耗尽/取消/重试/年代现有测试 |
| `tests/test_web_task_query_parameters.py` | PostgreSQL 方言 SQL 编译回归 |
| `tests/test_web_migration.py` | 幂等迁移与索引 SQL 回归；当前断言四条索引 SQL |
| `tests/test_web_live.py`, `tests/test_web_reconcile.py`, `tests/test_web_cli.py` | live/drain、提交保护及 CLI 回归；不存在 `tests/test_web_service.py` |
| `.idea/runConfigurations/Tieba_Backfill.xml` | 共享配置用 `.venv/Scripts/python.exe main.py --mode backfill`；实际运行可能另外带参数，不能拿此 XML 代替进程命令行 |

关键事实：`tasks.py` 导入的是 `tiebameow.models.orm.Thread`，实际表名 **`thread`**，主键是 **`(tid, create_time)`**。同 tid 可以多行。年代谓词不是 `research_thread.create_time`；已有 `ix_research_thread_create_time` 不能替代这里的基础 thread 访问。不能直接 JOIN 未归并的 thread，也不能用最新日期或 `MAX(create_time)` 代替“是否存在任何一条旧记录”。

本机配置核查值：`config.toml:178–191` 为 max_pages=1、max_expansions=10、timeout_seconds=90、rps=0.4、父楼缓存开启、TTL=300、max_targets=200、屏蔽资源、评论优先。它们不是本轮待修改项，也不保证当前旧进程已加载；不记录账号、Cookie、数据库密码或完整正文。

## 3. 必须保持的行为合同

### 3.1 eligible 和状态机

重用旧函数构造的 `eligible`，不要抄写一个近似版本：run 相同、attempts < max_attempts，且为 pending_web，或 failed_retryable 且 next_retry_at 为 SQL NULL/已到期，或 running 且 lease_until <= current_time。running 且 lease_until 为 SQL NULL **不满足**原 eligible，不能为了“修复脏数据”顺手领取。

- run 不存在或为 cancelled/canceled 时空返回；旧实现没有把所有 completed run 禁止领取，不能新增这类过滤。
- `task_keys=None` 不限制，`task_keys=[]` 立即空返回，不得退化成无限制领取。
- 硬 `min_thread_create_time` 保留现有 NOT EXISTS 旧记录逻辑；软 `priority_min_thread_create_time` 只排序，不排除老年。
- 领取时同事务内设置 running、attempts+1、lease_generation+1、全新 lease_token、owner、时间，且只新增一条相同 `(task_key, lease_generation)` 的 running attempt。
- 1450—1473 的耗尽收尾继续执行，包括候选空时；保留其 run/task_keys 范围和 lease_until NULL/到期条件，不额外套年代或类别过滤，不改变 last_error_type 的保留规则。
- 事务失败不得留下 attempt 计数增加而 attempt 行缺失的半写状态。过期旧 token、取消或 scope 更新后的结果仍由现有 reconcile 拒绝。

### 3.2 年代、SQL NULL 与类别

定义 `old(tid) = EXISTS(SELECT 1 FROM thread WHERE thread.tid=q.tid AND thread.create_time < cutoff)`。

- 没有基础 thread、只有 NULL 日期（若历史库允许）、等于 cutoff 的记录，均属于 `NOT old` 优先组；同 tid 有一旧一新两条，整体属于 old。
- IP-only **原表达式**是 `replace(CAST(requested_fields_json AS String), ' ', '') == '["ip_location_text"]'`。原函数按该文本表达式分层，不是 JSON 包含或 Python 集合相等。
- 评论优先开启时，成员是 comment，或 thread/post 且 IP-only 为 SQL TRUE/FALSE。thread/post 且表达式为 SQL UNKNOWN 时，旧循环的两层都不接纳，必须保持；未知 target_type 也不接纳。
- SQL NULL、JSON null、`[]`、字符串化异常值、字段顺序不同、IP加其他字段，必须逐一用原表达式对照。JSON null 文本可能是 `'null'`，不能等同 SQL NULL。
- 未知 IP 是待补状态，不等于不存在、不适用或成功；字段/IP cutoff 的业务逻辑留在原 enqueue/preflight/reconcile，不塞入本次候选优化。

### 3.3 顺序与并发

实际慢路径层顺序是年代在外：优先年代 comment → 优先年代 thread/post 非纯IP → 优先年代 thread/post 纯IP → 老年代同三层。**不是**全年代 comment 都优于现代非comment。

无 `newest_first` 时层内排序完整保留：attempts ASC、priority DESC、target_type ASC、tid ASC、parent_post_pid ASC、target_id ASC、created_at ASC、task_key ASC。保留数据库原 NULL 排序，不能加 COALESCE 或修改 ASC/DESC。

承诺静止数据、相同锁集合下与旧实现顺序和候选集合一致；不承诺 READ COMMITTED 并发写入时每次 key 都相同。旧循环各 SELECT 可取不同语句快照，单语句取一个快照。新提交任务不缓存为缺失，后续领取可见；其实际等待仍受既有优先级和可用容量影响，不承诺无限高优先积压下绝对无饥饿。

## 4. 优先方案和淘汰条件

### 首选试验：单语句窄 key 领取，沿用现有写入和收尾

仅对 PostgreSQL 且 `prioritize_comments=True`、`priority_min_thread_create_time is not None`、`min_thread_create_time is None`、`newest_first=False` 的实测慢组合启用。其他组合不动。选型在副本完成后才改正式 dispatch，不增加未经必要性证明的可配置开关。

同语句内按“原 old EXISTS 的 CASE + 原三类 CASE + 原完整排序”返回并锁住 key，LIMIT 和 `FOR UPDATE OF research_web_enrichment_task SKIP LOCKED` 必须同层；随后同事务回读已锁 ORM 行并恢复 key 顺序。只窄化返回，不预限选未锁 key，不多租任务，不提前增加 attempt。

下面是新增内部 helper 的完整核心，放在 `tasks.py` 的租赁函数前。缺少的 `or_` 从 sqlalchemy 现有 import 加入。helper 不处理公共参数验证、eligible 构造和状态变更：

```python
def _priority_lease_key_statement(*, eligible, cutoff: datetime, limit: int):
    q = ResearchWebEnrichmentTask
    old = exists(select(1).where(Thread.tid == q.tid, Thread.create_time < cutoff))
    ip_only = func.replace(cast(q.requested_fields_json, String), " ", "") == '["ip_location_text"]'
    non_comment = q.target_type.in_(("thread", "post"))
    member = or_(q.target_type == "comment", and_(non_comment, or_(ip_only, ~ip_only)))
    category = case((q.target_type == "comment", 0), (ip_only, 2), else_=1)
    return (
        select(q.task_key)
        .where(eligible, member)
        .order_by(
            case((old, 1), else_=0), category,
            q.attempts.asc(), q.priority.desc(), q.target_type.asc(), q.tid.asc(),
            q.parent_post_pid.asc(), q.target_id.asc(), q.created_at.asc(), q.task_key.asc(),
        )
        .limit(limit)
        .with_for_update(of=q, skip_locked=True)
    )
```

在原 eligible 构造完成、候选循环开始前选路径；SQL 执行、ORM 回读仍处于原 `session.begin()` 内。`session.get_bind()` 在现有 SQLite adapter 可用：

```python
use_priority_keys = (
    session.get_bind().dialect.name == "postgresql"
    and prioritize_comments
    and priority_min_thread_create_time is not None
    and min_thread_create_time is None
    and not newest_first
)
if use_priority_keys:
    keys = list((await session.scalars(_priority_lease_key_statement(
        eligible=eligible, cutoff=priority_min_thread_create_time, limit=limit,
    ))).all())
    selected = list((await session.scalars(
        select(ResearchWebEnrichmentTask).where(ResearchWebEnrichmentTask.task_key.in_(keys))
    )).all()) if keys else []
    by_key = {row.task_key: row for row in selected}
    rows = [by_key[key] for key in keys]
else:
    # 保留现有 era_filters/comment_tier_specs 循环原代码块。
    rows = []
```

上面 `else` 的 `rows=[]` 只是标示插入位置，执行者必须将**当前完整候选循环原样移入 else**，不能以此替代旧实现；原代码 `seen_task_keys` 初始化也留在该分支。后续 1407—1473 的写入/收尾公用一次，不能执行两遍。不要在内部异常时静默回退重领，避免未知提交状态下重复计数；异常按原事务回滚。

**为什么只列为试验：**单语句可能对大量候选执行 EXISTS 并排序，比两空层更慢；窄 key 不会自动消除读取 JSON 和访问堆表成本。真实规模基准不通过就不能上线此路径。

可在同一个 helper 中比较第二个 SQL 形态：`SELECT DISTINCT tid FROM thread WHERE create_time < cutoff` 形成 old_tids 子查询，LEFT JOIN 任务后用 `old_tids.tid IS NOT NULL` 判旧。DISTINCT 必须先归并，`FOR UPDATE OF q` 只锁任务，不能让外层成为 DISTINCT/GROUP BY 锁查询。不增加持久化年代标签，避免基础日期更新时标签过期。两种形态择一交付，不能默认用未归并 thread JOIN。

### 简单备选：保留循环，验证匹配实际默认排序的部分索引

现有两条 active lease 索引含 tid DESC 且字段前缀不同；当前默认 tid ASC、priority DESC 混合方向不能用“反向扫描一下就一致”概括。先在副本新增下面一条，保留旧循环；比较整次领取时间和写放大。索引不是 guaranteed fix，old/新年代残余过滤仍可能扫描很远。

```sql
CREATE INDEX CONCURRENTLY ix_rwt_active_lease_default_v2
ON research_web_enrichment_task
(run_id, attempts ASC, priority DESC, target_type ASC, tid ASC,
 parent_post_pid ASC, target_id ASC, created_at ASC, task_key ASC)
WHERE status IN ('pending_web', 'failed_retryable', 'running')
  AND attempts < max_attempts;
```

若 EXPLAIN 证实对纯IP/非IP分类仍有大量过滤，再分别评估表达式完全一致的类别部分索引。不得一次创建多条“可能有用”的索引。基础 thread 若已用主键 tid 范围探测则不盲加日期索引；仅当归并 old_tids 确有收益再评估 `(create_time,tid)`。索引结构必须从实际查询计划和存储成本决定。

### 不采用：空层负缓存、跳过未知字段或批量状态清理

首轮不记录“此层空，未来 N 秒不查”的跨调用状态。新入队、retry 到期、lease 过期、scope 新代、线程日期补全、手动恢复都可能使层变非空，enqueue 内存通知不能覆盖另一进程或恢复后的写入。基于 TTL 最终会再看不等于保持既有优先级语义。即使未来另立缓存方案，也必须以 durable 失效版本覆盖所有写入口、时间到期和重启，并保留权威扫描；本计划不要求引入这些复杂机制。

## 5. 任务 1：冻结行为合同和可重复基线

**Files:** 修改 `tests/test_web_tasks.py`；新增 `tests/test_web_leasing_postgres.py`（后续 PG 验证共用），不修改生产数据。读取本文件第 2 节源码。

**Interfaces:** 沿用 `lease_web_enrichment_tasks(async_sessionmaker_, run_id, worker_id, *, limit=1, lease_seconds=240, task_keys=None, now=None, min_thread_create_time=None, priority_min_thread_create_time=None, prioritize_comments=False, newest_first=False)`，不更改返回 `list[WebEnrichmentTaskLease]`。

- [x] 记录 `git status --short`、HEAD、Python版本、PG版本、隔离库脱敏 host/db_name、当前参数与索引定义；见 `docs/WEB_LEASING_VALIDATION.md` 和 evidence JSON。未启动生产爬虫。
- [x] 在 `tests/test_web_tasks.py` 新增默认排序测试，把已有 `test_tiered_lease_limit_one_matches_full_batch_priority_order` 的 seed 复用为该文件内的 fixture，保留原 `newest_first=True` 测试，再新增 `False` 参数和同层多 tid 的反向样本；禁止只把旧测试参数机械改掉而丢覆盖。
- [x] 加一个直接验证候选 key helper 的失败用例，先不创建 helper；下面代码可直接添加到该测试文件，使用已有 research_db。期望先因 helper 缺失而失败，再由任务 2 实现。

```python
@pytest.mark.asyncio
async def test_priority_key_candidate_keeps_unknown_year_and_ip_only(research_db):
    engine, maker = research_db
    BaseThread.__table__.create(engine, checkfirst=True)
    summary = await enqueue_web_enrichment_tasks(
        maker, "run-web-001", ["ip_location_text"],
        target_type="thread", target_ids=[1001], only_missing_fields=True,
    )
    with Session(engine) as session:
        stmt = web_tasks_mod._priority_lease_key_statement(
            eligible=ResearchWebEnrichmentTask.task_key.in_(summary.task_keys),
            cutoff=datetime(2021, 1, 1, tzinfo=SHANGHAI_TZ), limit=1,
        )
        assert session.scalars(stmt).all() == list(summary.task_keys)
        task = session.get(ResearchWebEnrichmentTask, summary.task_keys[0])
        assert task.status == "pending_web"
        assert task.attempts == 0
```

- [x] 运行旧路径本地回归并记录基线；新增helper用例的早期红灯由 helper 缺失触发，红灯与回归输出记录在实施会话。最终本地回归 `164 passed, 1 skipped`，无生产连接。
- [x] 用独立完整 PG 快照在同 run/参数/固定 now、limit 1/8 下比较六类场景，完整慢组合使用全队列；其余实库场景最多只抽 8 key 聚焦 slice，unknown-year 使用事务回滚临时 fixture。详见 matrix rollup；筛选场景不代表完整队列分布。
- [ ] 基准完整事务含候选、回读、attempt 写入及耗尽收尾，使用外层事务/savepoint并核对精确回滚。durable commit 延迟未量，矩阵 `commit_cost_ms` 为空；PG 正确性另有两个完整实验 worker 的真实提交与lease恢复测试。EXPLAIN 与计时 artifact 均在隔离 clone 上。
- [x] 先运行现有回归并提交只包含 tests 的契约：`git add tests/test_web_tasks.py tests/test_web_leasing_postgres.py`，`git commit -m "test: pin web leasing priority and lifecycle contract"`。新失败测试若采用分阶段红灯提交，标明后续任务依赖；最终提交前全部转绿。提交 `8cdc17e` 仅含契约测试；最终全套回归已转绿。

## 6. 任务 2：实现、验证窄 key 路径及 SQL 等价边界

**Files:** 修改 `src/research/web_fallback/tasks.py`、`tests/test_web_tasks.py`、`tests/test_web_task_query_parameters.py`。本阶段不要改 browser/reconcile/模型字段。

**Interfaces:** 新增 `_priority_lease_key_statement(*, eligible, cutoff: datetime, limit: int)` 返回 SQLAlchemy Select；公共函数签名不变。仅更换选 rows 的内部过程，领取事务和耗尽收尾共用旧实现。

- [x] 将第 4 节候选 helper 放入 `scripts/web_leasing_experiment.py` 供隔离 PG 测试和基准调用；正式模块在性能未达门槛后恢复为基线版本。
- [x] 添加 PG 方言编译测试，确认 `FOR UPDATE OF research_web_enrichment_task SKIP LOCKED`，有相同层的 LIMIT，无 candidate 预LIMIT 子查询、OFFSET、分页游标或只取部分未锁 key；原绑定参数传入，不拼接 run_id/date/task_keys。
- [x] 在隔离 PG 中逐项断言 key顺序与状态合同，包括 JSON 三值、cutoff 边界、无thread、多版本thread、attempt/token、筛选、耗尽及取消；真实 thread 日期列是复合主键，schema 禁止 NULL，因此未构造 NULL thread 日期。验证报告说明该限制。

| 维度 | 数据和必须断言 |
| --- | --- |
| 年代 | cutoff前1微秒/恰等于/后1微秒、无thread、可空历史日期；未知归优先，不被丢弃 |
| 多版本thread | 同tid一旧一新两行，反向插入也仍归旧，只返回一条任务/attempt |
| 类别 | comment先于同年代其他类型；现代纯IP先于老comment；非IP thread/post层内保持target_type字典序 |
| JSON三值 | SQL NULL、JSON null、空数组、IP单字段、IP+成长、字段顺序变动；以旧WHERE结果为oracle，不用Python真假值替代。正式模型requested_fields_json为NOT NULL，SQL NULL用表达式测试或遗留可空兼容表验证，不改变正式约束 |
| 排序 | attempts先于priority；priority方向；同层tid升序；parent NULL；created_at相同靠task_key决定；True路径旧排序不改 |
| 到期 | next_retry_at SQL NULL、未来、恰等于now；running lease未来/过期/恰等于now/NULL |
| 上限 | attempts=0/2/3且max=3；耗尽pending/failed/running(NULL或到期)按原收尾，未到期running不清空 |
| run/taskkeys | 不存在、cancelled/canceled、completed run；其他run；None/[]/单key/多个key；limit1与8完整顺序 |
| 选择路径 | PG慢组合启用；SQLite、newest=True、comment优先False、硬年份、无优先年份都走原路径 |

- [x] 固定 seed 的旧/新差分覆盖完整返回 key 序列及每个外层事务回滚后的初始 task 状态；未对两种策略的最终已提交状态逐字段差分，见验证报告。
- [x] 对性能候选未 dispatch；窄key路径未通过固定门槛，正式函数保持基线实现。实验 ORM 回读按锁定key顺序恢复；锁后候选丢失则抛错回滚。
- [x] 运行本地回归和真实 PG 测试；最终结果见验证报告。PG 测试实际调用隔离实验函数，SQLite 不用于证明 PG 分支正确性。
- [x] 因候选性能门槛失败，不提交生产 dispatch；正式模块恢复基线，候选仅留在隔离实验模块和测试中。
- [x] 将报告/evidence加入审计交付分支；见提交 `4bbd101`。

## 7. 任务 3：真实 PG 锁、快照与故障验证

**Files:** 新建/完善 `tests/test_web_leasing_postgres.py`；可在 `tests/test_web_task_query_parameters.py` 增加编译回归。不得复用生产连接默认值。

**Interfaces:** 测试专用 `TIEBA_LEASE_TEST_DATABASE_URL` 指向显式隔离库，缺少时skip；格式仅接纳 `postgresql+asyncpg`。测试用原公共函数和任务 2 helper，真实多连接异步 Session，不用 SQLite 假锁。

- [x] 为fixture加入保护：读取该变量，经 `sqlalchemy.engine.make_url` 核对 driver；数据库名须以 `_lease_test` 结尾；不满足就pytest.fail。不打印URL；每测使用独立schema，验证测试连接 `current_database()` 后才初始化。每测连接的search_path固定到该schema，使用同一schema下的独立连接验证锁；结束只清理该测试schema。
- [ ] PG 测试确实调用真实 asyncpg engine/独立schema并seed；但没有创建可空历史日期兼容表，因为真实 thread 日期列为复合主键、schema 禁止 NULL。未对外部库 ALTER。
- [x] 两个完整实验事务 worker 的 barrier/提交测试：A锁住首候选未提交，B应领取同层下一个；同层全锁时B领取后层候选；A rollback后该首候选重新可见；各提交只增加一次attempt。覆盖limit>1及不同run，验证无预LIMIT造成假空/漏补。该测试不是生产公共函数的双worker上线验证。
- [x] 快照测试：先让一次候选语句完成返回空，再在另一连接提交现代comment；下一次领取立刻看到它。再分别测试未来retry到期、lease到期、日期从未知变旧/变新、scope重入队和另一个进程手动恢复；无跨调用负缓存。
- [x] 单语句快照后一项新高优先任务提交，不要求插回已返回集合；下一次候选选择须按当前权威数据排序。不要在测试中把旧READ COMMITTED逐语句视图和新单语句视图强行断言完全一致。
- [x] 故障点：锁后回读前抛异常、ORM回读后attempt写入前抛异常、flush后commit前取消/断连，分别回滚并验证task与attempt原样；提交成功后模拟worker中断，待lease到期按预算恢复；超过上限按原failed_final收尾。已测取消；未注入物理断连。
- [x] 提交结果未知时，不自动再租同目标来“确认”；查询唯一 `(task_key,lease_generation)` 和当前token确定实际提交状态。构造旧token回写、scope更新/取消后迟到响应测试，验证observation和canonical字段未被污染。
- [x] 测试命令：在 `TIEBA_LEASE_TEST_DATABASE_URL` 指向 `127.0.0.1:55432/tieba_data_lease_test` 后实际运行 `pytest tests/test_web_leasing_postgres.py tests/test_web_task_query_parameters.py -q -rs`；结果 `15 passed`，其中 PG 测试13项均运行、无 PG skip。PG 18.7；warning 与命令见报告。
- [x] PG测试文件已随审计交付提交 `4bbd101`；原 `8cdc17e` 是仅测试契约提交。

## 8. 任务 4：基准择优、索引迁移与最小可观测性

**Files:** 修改 `tests/test_web_migration.py`、必要时 `src/research/migration.py`；新增 `scripts/benchmark_web_leasing.py`；按需修改 `service.py`/`tasks.py`计时。只把实测获益且准备交付的索引写入迁移。

**Interfaces:** 新脚本 CLI 已实现并测试，公开 `--strategy` 选项仅为 `tiered|priority-keys`。`priority-preaggregated-old-tids` 只作为交错runner内部实验策略，不暴露为 CLI 选择。CLI 拒绝非隔离数据库；本轮矩阵通过脚本交错runner写出 evidence JSON，不启动浏览器或真实采集；年份换算沿用 main 现有时区边界语义。

- [x] CLI 安全测试已加入 `tests/test_web_leasing_benchmark.py`，包括缺变量/非PG/非`_lease_test`库拒绝、正样本数、URL不入日志；`18 passed`。
- [ ] benchmark 记录策略、now、样本/分项/总时间、p50/p95/max、EXPLAIN buffers/temp spill、行级 rollback 检查；真实 commit 成本没有量（字段 `commit_cost_ms` 为空）。结论不把该指标写成已通过。
- [ ] 比较了三种交错策略（tiered、相关 EXISTS key、预聚合 old tids），12组每组30个三策略配对；完整队列仅慢组合，其他实库场景用最多8 task_key slices，unknown-year为事务回滚合成行。v2索引在矩阵前已安装，cache顺序不匹配；无cold-cache、DB CPU/I/O、API入队延迟测量，详见 report 和 rollup。
- [x] 窄key路径未达到第10节门槛；正式 dispatch/helper 已从 `src/research/web_fallback/tasks.py` 移除，保留有效契约、PG差分和性能失败报告，未上线劣解。
- [x] v2索引只在隔离 clone 用独立 autocommit `CREATE INDEX CONCURRENTLY` 测试，`lock_timeout=5s`、`statement_timeout=30min`，并确认 valid/ready；未加入生产 migration。
- [x] 未添加生产在线建索引helper或小型新库迁移路径；本轮无生产索引DDL。
- [x] 没有入选生产索引或helper，故未改 migration.py 或索引断言；也未加生产计时日志。
- [x] 将已测实验、CLI与manifest工具、验证报告和原始evidence纳入审计分支 `codex/web-task-leasing-evaluation`，提交 `4bbd101`；远端核验稍后记录。

## 9. 任务 5：无损切换、回滚与文档交付

**Files:** 修改 `README.md` 中相关性能/配置说明及新增实现验证报告 `docs/WEB_LEASING_VALIDATION.md`；如只交付索引，说明新增索引的独立运行方式。不要修改本机账号/配置或PyCharm个人工作区来代替正式方案。

- [x] 最终本地回归 `164 passed, 1 skipped`、PG编译+实执行 `15 passed`、benchmark/manifest CLI safety `24 passed`。改动Python文件 Ruff 除三处原有 PT018 外通过；见报告。未把未运行测试计入结果。
- [x] 整理diff、测试、12组基准、快照恢复数据核验和验证报告。候选未达门槛；生产切换未授权且未执行，正式代码保持baseline。
- [ ] 经上线授权后，先正常停止单个实际爬虫，让当前事务退出；不能同时启动两个共用profile的浏览器爬虫。记录run_id、真实原始CLI、backfill_sort、scope/checkpoint、task/attempt/observation关键计数与主键清单。不要杀进程导致未核实的半切换。
- [ ] 使用同run恢复，保留所有原参数；原排序REPLY才保留`--backfill-sort reply`，原有`--min-thread-year`/`--api-continue-older`/评论优先也照旧。真实CLI支持 `--resume --run-id`，没有通用`--web-only`。`drain-pending`不允许`--resume`、`--min-thread-year`、`--newest-first`、`--api-continue-older`、`--prioritize-web-comments`，不能拼一个不存在的恢复命令。
- [ ] 当前无`--newest-first`，恢复仍不加；不自动加入`--reset-web-worker-failures`，该参数会重置指定崩溃原因任务，属于单独变更。`python main.py --help`及`python -m src.research --help`是只读核实入口；不要仅为验证CLI运行实际采集命令。
- [ ] 先观察15分钟，再连续60分钟；记录第10节指标及新增任务哨兵。生产哨兵只跟踪自然发生的真实入队及到期任务，不人工插任务或改时间；人工造数、强制过期和故障注入只在隔离副本。若任何数据合同失败立即正常停新进程、回退租赁代码/旧程序，再用同run原参数恢复。保留新增attempt和字段证据，不能把任务表恢复到旧备份。
- [ ] 回退时已有新lease和token与旧实现兼容：等待正常完成或原lease到期，遵守attempt上限；不能清空全部lease强行重跑。新增索引可先留着；若有明确资源风险，经授权独立 `DROP INDEX CONCURRENTLY` 删除本次新索引，其他索引不动。
- [x] 已将完整快照恢复到隔离、默认只读的 audit clone；21张 public 基础表共15,243,739行的 rowcount 和全列 row JSON SHA-256 与 lease-test clone 相同。该范围不代表PITR灾难恢复演练。
- [x] evidence已推送到codex分支后，按精确datadir正常停止本轮55432 clone，只删除本轮snapshot/log和lease-test datadir；5432仍接受连接，原 `.local/postgresql/data`、`data-initial-attempt`、`pgsql`、`postgresql.log` 等保留。
- [x] README 与验证报告已提交，写明性能未通过、生产未切换、数据完整性未被租赁实验证明；仍未知的06:58变化和未补字段不作过度归因。

## 10. 可判定的验收门槛

### 正确性门槛（任何一项失败都禁止上线）

1. 固定数据/相同锁集合下，新旧候选集合及完整顺序100%一致；limit=1逐次与批量结果一致；多版本thread无重复，无未知年份漏选，无SQL三值成员扩大。
2. 真PG两worker无重复提交领取；锁定首候选不造成假空；故障前后task和attempt一致；旧token/scope迟到写回拒绝；原耗尽/取消/手动恢复行为完全保留。
3. 新任务、到期retry/lease和scope新代在后续候选语句可见。隔离可控无高优先积压测试中，新高优先任务应在下一次领取被选择；业务观察不承诺有无限积压时固定时限。
4. 迁移不修改任何业务行；停写快照上的迁移前后所有业务表逐主键清单及重要字段一致，不仅比较COUNT。上线后用基线主键存在性、append-only记录保留性和合法状态转移核对，不能要求运行中的task状态与旧快照逐字相同。
5. 现有canonical非空字段不得因优化变空；身份、missing_reasons、field_sources、observation证据、scope/checkpoint不得无依据改变；新增成功状态均有原reconcile认可的证据。未知/缺失保持可追踪，不伪造补齐。

### 性能门槛（以下为本计划建议值，实施前确认并固定，不事后改口径）

- 实际慢组合、真实规模副本、完整锁领取事务：总领取p50至少比基线降低50%，p95至少降低30%；目标p95≤1秒。若目标达不到而相对收益通过，须明确报告并经审阅决定是否接受，不能自行宣称完全通过。
- 评论非空、全空、老年代和混合重试场景p95不得比各自基线恶化超过10%；30样本有噪声时扩到100并报告置信范围，不挑样本。
- 同时记录DB CPU/读写/temp spill和其他API入队延迟，不能通过把成本转到enqueue/启动或长期占内存来换领取数字；单次事务持续时间、锁冲突不得退化。
- 线上相同参数连续60分钟：领取等待占比明显下降；attempt吞吐、有效新增字段/目标、失败原因分布分别报告。净补量受目标构成影响，不把“必须回到05时1128”设为无证据承诺。
- 浏览器rps、目标超时、retry预算、身份验证、字段覆盖策略均未降低。若SQL加速而有效补齐仍接近零，保留优化的真实结果并另立字段/页面原因诊断，不通过重置失败任务掩饰。

### 最终必须交付的证据

- 最终commit/修改文件、Python/PG版本、无敏感信息的原运行参数和选择的查询策略。
- 静态/PG真实执行测试报告，所有skip及原因，SQL编译/计划（有锁与无锁分别标明）。
- 30次以上交错基准原始CSV/JSON与摘要，副本规模和各层权威计数（用EXISTS或归并tid，不用会增行的JOIN）。
- 数据主键/关键字段保留、attempt-token一致性和增量哨兵报告；索引大小、有效性及迁移失败处理演练。
- 实际上线与否、观察窗口、回滚代码版本、恢复原CLI的方法，以及仍未解释的06:58变化和未补字段。

## 11. 接手开始与结束检查

- [x] 阅读本文件和 `AGENTS.md`，按用户指定模型在本环境执行并核对HEAD/模型；执行环境及证据见报告。
- [x] 已声明仅隔离副本实现与验证；生产部署不在授权范围。
- [x] 重读实际函数和测试，并根据实际执行范围在本计划中记录偏差。
- [x] 按正确性、真实PG验证、基准、选择顺序执行；门槛失败后清理正式路径，不做上线结论。
- [x] 验证报告包含实现变化、正确性证据、实测结果、数据保留状态、未上线和限制。
