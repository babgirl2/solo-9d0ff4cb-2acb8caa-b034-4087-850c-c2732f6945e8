# 只读查询 API（带守护的 PostgreSQL 连接池）+ 表结构契约核验

数据库值班场景：多个应用共用有限的 PostgreSQL 连接。客户端等慢 SQL 超时后，
查询可能仍占着会话；未清理的事务也可能影响下一个请求。本服务用
FastAPI + 自研异步连接池解决这些问题，并提供 items 表的结构契约核验：

- 每个请求可**分别设置**“等待连接的超时”（`acquire_timeout`）和
  “执行查询的超时”（`query_timeout`）；
- 排队中的请求被取消后**立即释放队列名额**（排队不占用连接）；
- 查询超时、客户端断开、SQL 报错后，连接标记为“脏”，**在确认会话
  状态已清理之前绝不再借出**：先做服务端取消（`pg_cancel_backend` 等价的
  CancelRequest）、回滚遗留事务、再用 `SELECT 1` 验证；无法确认的一律
  **关闭并更换新连接**；
- 连接数有硬上限：每条连接始终属于一个槽位，更换时先关旧再开新，
  取消与归还交错也不会越限；
- 会话级只读（`default_transaction_read_only=on`），本 API 只暴露
  固定的 SELECT 查询，不执行任意 SQL。
- **表结构契约**：值班 DBA 提交带修订号的期望结构（列、类型、默认值、
  索引），服务读取 `items` 实际结构并返回缺失 / 漂移 / 多余项；只有
  完全一致才把该修订写入已确认状态。确认状态持久化在 PostgreSQL，
  重启后仍可查询；并发核验时较旧修订不会覆盖较新确认，核验失败
  不写任何状态。

## 快速开始

```bash
docker compose up --build
```

- API 文档（Swagger UI）：http://localhost:8000/docs
- 连接池指标：http://localhost:8000/pool/stats
- PostgreSQL：`localhost:5432`，用户/密码/库均为 `app`/`app`/`demo`

连接池大小用环境变量 `POOL_SIZE` 控制（默认 4，见 `docker-compose.yml`）。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/query/normal` | 普通查询（`SELECT ... FROM items LIMIT n`） |
| POST | `/query/slow` | 延时查询（`SELECT pg_sleep(n)`），模拟慢 SQL |
| POST | `/query/error` | 报错查询：`autocommit` 单语句报错；`transaction` 在 `BEGIN` 后报错，故意留下失败事务 |
| GET | `/pool/stats` | 连接池指标：`in_use`（在用数）、`waiting`（等待数）、`idle`、`cleaning`、`opened_connections` 及各类计数器 |
| POST | `/demo/burst` | 后台并发发起 n 个慢查询，便于在 `/pool/stats` 观察排队 |
| GET | `/schema/actual` | items 的实际结构：列（名、类型、是否可空、默认值）、索引（名、键列、唯一/主键、方法、谓词）及指纹 |
| POST | `/schema/contract/verify` | 提交带修订号的期望结构并核验；一致且修订更新才确认 |
| GET | `/schema/contract/status` | 当前已确认的修订、时间与契约（数据库持久化，重启不丢） |

查询类接口的请求体都支持 `acquire_timeout` / `query_timeout`（秒，`null` 表示不限）。

响应码约定：`200` 成功；`503` 等连接超时（或契约状态存储不可用）；
`504` 查询执行超时；`400` SQL 错误；`422` 请求体校验失败；
`502` 连接级故障（如后端被杀）；`499` 客户端中途断开。

## 表结构契约核验

`POST /schema/contract/verify` 请求体：

```json
{
  "revision": 7,
  "columns": [
    {"name": "id", "type": "integer", "nullable": false,
     "default": "nextval('items_id_seq'::regclass)"},
    {"name": "name", "type": "text", "nullable": false, "default": null},
    {"name": "price", "type": "numeric(10,2)", "nullable": false, "default": null}
  ],
  "indexes": [
    {"name": "items_pkey", "columns": ["id"], "unique": true,
     "primary": true, "method": "btree", "where": null}
  ]
}
```

最省事的构造方式：先 `GET /schema/actual`，把返回的 `columns` / `indexes`
原样复制进来，再补上 `revision`。

响应关键字段：

- `matched`：实际结构与期望结构是否完全一致；
- `outcome`：
  - `confirmed`：一致且修订更新，已写入确认状态；
  - `stale_revision`：一致但提交的修订不新于已确认修订，**未写入**；
  - `mismatch`：存在缺失 / 漂移 / 多余项，**未写入**（已确认结果保持原样）；
- `state_updated`：本次是否真的写了确认状态；
- `confirmed_revision` / `confirmed_at`：操作结束后的当前确认状态；
- `differences.missing` / `drift` / `extra`：缺失项（期望有、实际无）、
  漂移项（同名但字段不同，带 `expected` / `actual`）、多余项（实际有、期望无）。

比较语义：

- 列与索引按**名字**配对，顺序不参与比较；
- 类型、默认值、索引谓词文本先规范化再比较：引号外折叠大小写与
  空白、去掉括号/逗号/冒号等标点两侧空白（所以 `numeric(10, 2)` 与
  `numeric(10,2)` 视为相同），单引号字符串与双引号标识符内部逐字保留；
- 列的 `nullable`、索引的 `unique` / `primary` / `method` / `where`
  以及键列顺序都参与比较；
- 实际表不存在时，所有期望列与索引都算缺失。

并发与持久化：

- 确认状态保存在 `schema_contract_state` 表（API 启动时自动建表），
  写入语句是
  `ON CONFLICT (contract_name) DO UPDATE ... WHERE revision <= EXCLUDED.revision`，
  旧修订在数据库层面被拒绝——即使多副本并发也不会回退；
- 核验不一致时**根本不执行写语句**，因此失败请求不可能改动已确认结果；
- 状态读取每次直接查库，重启 / 新副本启动后立刻能看到当前确认状态。

契约读取经只读连接池完成（一条 SQL 同时取列与索引，快照一致）；
确认状态写入使用一条独立可写连接（`application_name=schema-contract-store`），
不占用也不改变只读连接池的语义。

## 在 /docs 里演示

1. **排队**：先 `POST /demo/burst`（默认 8 个 3 秒慢查询，池只有 4 条
   连接），立刻反复 `GET /pool/stats`，可看到 `in_use=4, waiting=4`。
2. **等连接超时**：池被 burst 占满时，`POST /query/slow` 设
   `acquire_timeout=1`，约 1 秒后返回 `503`。
3. **查询超时**：`POST /query/slow` 设 `delay_seconds=10, query_timeout=1`，
   约 1 秒后返回 `504`；`/pool/stats` 里 `cleaning` 短暂为 1（服务端
   取消 + 验证会话），随后恢复，`counters.recycled` 或 `replaced` 加一。
4. **SQL 报错**：`POST /query/error`，`mode=transaction` 会留下失败
   事务；连接池回滚并验证后才复用（`counters.recycled` 加一）。
5. **客户端取消**：用 `curl` 发一个慢查询后按 `Ctrl-C` 中断，
   `/pool/stats` 的 `waiting`/`in_use` 会立刻回落，
   `counters.queue_cancelled` 或 `client_disconnects` 加一。

### 表结构契约

6. **读取实际结构**：`GET /schema/actual`，确认返回 `id/name/price`
   与主键索引 `items_pkey`。
7. **确认修订**：`POST /schema/contract/verify`，`revision=1`，其余字段
   照抄 `/schema/actual`。返回 `outcome=confirmed`、`state_updated=true`；
   随后 `GET /schema/contract/status` 显示 `revision=1`。
8. **旧修订不覆盖**：把同一个请求体原样重发（同修订 `revision=1`），
   返回 `outcome=stale_revision`、`state_updated=false`，
   `confirmed_at` 不变。更小的修订同理；`revision` 必须是 ≥1 的整数，
   否则是 `422`。
9. **核验失败保留**：把 `price` 类型改成 `numeric(12,2)`、`revision=9`
   再发，返回 `outcome=mismatch`，`differences.drift` 列出该字段的
   `expected`/`actual`；`status` 仍是 `revision=1`。
10. **缺失与多余**：删掉请求体里某个列 / 索引，或额外加一个不存在的
    索引，返回的 `missing` / `extra` 会列出它们。
11. **并发核验**：同时发多个 `revision` 不同（有的结构正确、有的错误）
    的请求。最终 `status` 的修订等于“结构正确且最大的修订”，
    错误请求从未写入；这依赖数据库的原子条件更新，多副本同样成立。
12. **重启保留**：`docker compose restart api` 后再次
    `GET /schema/contract/status`，修订、时间、契约都还在。

## 自测

```bash
pip install -r tests/requirements.txt
# 可选：提供 psql 连接串后，会额外做服务端核对
# （连接数不超过上限、无残留活跃查询、无失败事务）
export PSQL="postgresql://app:app@127.0.0.1:5432/demo"
python tests/selftest.py
```

覆盖：普通查询、排队与并发上限、等连接超时、排队取消释放名额、
查询超时后的连接清理/更换、两类 SQL 报错后的复用、客户端断开、
以及取消与归还交错的压力测试（全程校验
`idle + in_use + cleaning == size` 且 `opened_connections <= size`）。

契约核验自测：

```bash
python tests/contract_selftest.py
# 可选：第二个 API 实例（同一数据库），并发请求会分布到两个进程，
# 验证旧修订保护不是靠单进程锁；同时校验跨进程状态读取
export BASE_URL_2=http://127.0.0.1:8001
# 可选：DDL 检查需要可写连接（默认 postgresql://app:app@127.0.0.1:5432/demo）
export PG_DSN=postgresql://app:app@127.0.0.1:5432/demo
export ALLOW_DDL=1
python tests/contract_selftest.py
```

覆盖：实际结构读取、匹配确认、同/旧修订重放不覆盖（`confirmed_at`
不变）、类型/可空/默认值漂移、缺失列/索引、多余列/索引、临时索引
DDL 的检出与恢复、并发 100 个乱序请求（含错误结构）后最终修订为
成功写入的最大修订、旧修订在竞态后仍被拒绝、跨进程读取一致、
以及原有查询接口与连接池行为不回归。

## 关键设计

- **槽位模型**：池大小固定，每条连接处于 `idle / in_use / cleaning`
  三态之一；更换连接时先关闭旧连接再创建新连接，因此打开的连接数
  永远不会超过上限。
- **排队不持名额**：`acquire()` 的等待者只挂在条件变量上，被取消
  （如客户端断开）时从队列移除即可，不会泄漏连接。
- **脏连接不出借**：归还时若连接可能仍在执行查询（超时/断开）或
  刚发生 SQL 错误，则转入后台清理：先发服务端取消并等待查询任务
  收尾，再回滚遗留事务，最后 `SELECT 1` 验证会话空闲；任何一步失败
  即关闭并新建连接顶替。清理期间该槽位不可借出。
- **借出前把关**：借出时先做本地状态检查；空闲超过
  `checkout_verify_after` 秒（默认 10）的连接额外做一次 `SELECT 1`
  活性验证，防止数据库重启后把已死的空闲连接借给请求。
- **契约核验**：列与索引用一条 SQL 从 `pg_catalog` 一次取回（同一
  快照）；比较前对类型/默认值文本做保守规范化，避免格式差异误报；
  指纹是规范形式的 SHA-256，用于快速判断“提交的契约是否就是已确认
  的那一份”。确认状态单独一张表，写入用带 `WHERE revision <=` 的
  upsert 原子完成，天然抗并发与多副本；失败路径不执行写语句。

## 已知限制

- 连接关闭失败（如对端无响应且超时）时，客户端按已关闭记账，服务端
  可能短暂残留连接，依赖 PostgreSQL 的 TCP keepalive 最终回收；
  `/pool/stats` 的 `opened_connections` 是客户端视角。
- 排队唤醒不保证严格 FIFO（`asyncio.Condition` 语义），极端情况下
  可能有请求等待偏久，但都会在自己的 `acquire_timeout` 内得到确定结果。
- 单进程单事件循环；多副本部署时每个进程各有自己的连接池，
  总连接数 = 副本数 × `POOL_SIZE`，需要值班员按此规划。
- 活性验证只在“借出时”进行；验证通过与实际执行之间的极短窗口内
  连接仍可能失效（此时该请求报错、连接被更换，属正常兜底路径）。
- 契约核验只覆盖 `items` 表，且只比较列与索引（不含约束、触发器、
  权限、owner、分区等）；索引表达式按 `pg_get_indexdef` 文本比较，
  语义等价但写法不同的表达式会被判为漂移。
- 类型规范化是文本级的，不做 PostgreSQL 类型别名归一（如
  `int4` 与 `integer`），建议从 `/schema/actual` 复制类型文本。
- 核验与“确认写入”之间实际结构仍可能被他人改动（TOCTOU）；本接口
  保证的是“核验时刻一致”，不锁表，也不阻止 DDL。
- 契约状态存储使用一条独立连接；该连接断开时会重连重试一次，
  仍失败则接口返回 503（只读查询接口不受影响）。
