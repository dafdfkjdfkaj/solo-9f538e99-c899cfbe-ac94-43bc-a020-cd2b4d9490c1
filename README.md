# CDN 回源字节归约结算 API

按天汇总各站点 CDN 回源字节数。服务用 FastAPI + SQLite 实现, 在 `/docs` 里
按当天的日志分片清单开作业; 计算节点按 (分片, 尝试号) 上传各站点的字节小计,
交卷时声明批数; 服务按分片选出**首个批次齐全且交卷成功的尝试**, 并在其他分片
还在跑的时候就能按批归约胜出的批次, 每批只计一次。

## 快速开始

### Docker Compose

```bash
docker compose up --build -d
# 打开 http://localhost:8000/docs
curl -s localhost:8000/healthz
```

SQLite 文件落在命名卷 `settlement-data` 的 `/data/settlement.db`,
`docker compose down` 不会丢数据 (要清空请 `docker compose down -v`)。

### 本地运行

```bash
make dev-install          # 建 .venv 并装依赖 (需要 python3-venv; 或见下方 uv 用法)
make test                 # 单元 + 并发测试
make serve                # http://127.0.0.1:8000/docs
make trial                # 自起 uvicorn 做并发交卷 + 归约中途 kill -9 的试跑
```

没有 venv 模块时可用 [uv](https://docs.astral.sh/uv/):

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements-dev.txt
```

数据库路径由环境变量 `CDN_SETTLEMENT_DB` 指定, 默认 `./data/settlement.db`。

## 接口与流程

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/jobs` | 用当天的日志分片清单开作业 (幂等; 同一天换清单则 409) |
| GET | `/jobs` | 列出已开的作业及是否全部完成 |
| GET | `/jobs/{day}` | 查看某天的分片清单 |
| POST | `/attempts` | 计算节点交卷: 上传批次小计 + 声明批数 |
| POST | `/reduce` | 归约胜出尝试的批次, 每次最多 `max_batches` 批 |
| GET | `/settlement?day=YYYY-MM-DD` | 查询进度; 未完成只列未完成分片, 完成后给出站点总量 |
| GET | `/healthz` | 健康检查 (含 schema 版本) |

完整字段说明见 `/docs` (OpenAPI 3)。

### 1. 开作业

```bash
curl -X POST localhost:8000/jobs -H 'content-type: application/json' -d '{
  "day": "2026-11-22",
  "shards": ["access-2026-11-22-000", "access-2026-11-22-001"]
}'
```

同一天重复开作业是幂等的 (`created=false`); 分片集合不同则 `409 manifest_conflict`。

### 2. 交卷

`attempts` 消息里 `batch_count` 是交卷时声明的批数, `batches` 是本批上传的批次,
批号须落在 `1..batch_count`:

```bash
curl -X POST localhost:8000/attempts -H 'content-type: application/json' -d '{
  "day": "2026-11-22",
  "shard": "access-2026-11-22-000",
  "attempt_no": 1,
  "node": "compute-17",
  "batch_count": 3,
  "batches": [
    {"batch_no": 1, "sites": {"cdn-a.example": 1048576, "cdn-b.example": 524288}}
  ]
}' | jq
```

- 可以分多次上传不同批号; 当 `1..batch_count` 全部到齐即"批次齐全、交卷成功"。
- **胜出规则**: 每个 (day, shard) 只采用**首个**批次齐全且交卷成功的尝试。
  落败尝试交卷返回 `409 attempt_superseded` (附 `winner_attempt_no`)。
- **原样重传**: 同一尝试的同号批次, 站点小计完全一致 (按站点字典规范化比较)
  则沿用原回执 (`status=replayed`, 回执 id 不变), 不会重复落库。
- **冲突**: 同号批次小计有变 (`409 batch_conflict`, 附 `conflicting_batches`),
  且整张请求回滚, 不会部分写入; 同一尝试前后声明的批数不一致也是 409
  (`batch_count_conflict`)。

`POST /attempts` 的回执会带 `stored_batches`(该尝试已到齐的批号)、
`attempt_complete`、`is_winner` 和 `winner_attempt_no`。

### 3. 归约

```bash
curl -X POST localhost:8000/reduce -H 'content-type: application/json' -d '{
  "day": "2026-11-22",
  "max_batches": 2
}' | jq
```

- **不必等其它分片**: 只要某个分片已有胜出尝试, 就可以开始归约 (全局调用会跳过
  还没有胜出尝试的分片; 用 `shard` 只归约指定分片, 若该分片还没有胜出尝试则
  返回 `409 shard_not_ready`)。
- **按批限流**: 每次最多处理 `max_batches` 批 (跨分片累计), 响应里的
  `processed_batches` 是本次实际处理数。
- **计入与清除同事务**: 每批的站点小计累加与 `sites_json` 清空在同一个 SQLite
  事务里提交。进程被 kill、请求超时重试、服务重启后, 只会看到"已完整提交"或
  "完全未提交"两种状态, 因此**每批只计一次**; 重复调用 `/reduce` 会继续归约
  剩余批次, 已完成的批返回 0。

### 4. 查询

```bash
curl 'localhost:8000/settlement?day=2026-11-22' | jq
```

- 未全部完成: `complete=false`, `settlement=null`, `shards` / `pending_shards`
  只列出还没归约完的分片 (含尚未交卷的分片), 并给出每片的胜出尝试号与
  已归约/剩余批数。
- 全部完成: `complete=true`, `settlement` 为 `{site: bytes}`。
- `include_complete=true` 可让 `shards` 也返回已完成的分片 (便于观测)。

## 数据模型 (SQLite)

| 表 | 作用 |
| --- | --- |
| `jobs` / `shards` | 作业与分片清单 (`shards.winner_attempt_no` 记录胜出尝试) |
| `attempts` | 尝试元数据 (`batch_count`, `completed_at`) |
| `batches` | 批次: `sites_json` 正文、`content_hash` 判重、`receipt_id`、`reduced_at` 闸门 |
| `settlements` | 按 (day, site) 的累计字节 |

WAL 模式 + `BEGIN IMMEDIATE` 写事务 + `busy_timeout=30s`: 并发交卷/归约时
写操作串行化, 读不阻塞。归约时胜出尝试确定后立即丢弃落败尝试的正文, 不参与结算。

## 一致性保证 (对应需求)

| 需求 | 实现 |
| --- | --- |
| 同一分片只采用首个批次齐全且交卷成功的尝试 | `submit_attempt` 在单个写事务内检查 `shards.winner_attempt_no` 并原子写入; 并发下 SQLite 写锁即"第一个"的判定依据 |
| 同尝试同批原样重传沿用回执 | 比较 `content_hash` (站点字典规范化后的 SHA-256), 一致则复用 `receipt_id` |
| 小计有变报冲突 | 返回 `409 batch_conflict` 并列出冲突批号, 整个请求回滚 |
| 其他分片还在跑时可归约胜出的批次 | `/reduce` 遍历清单中已有胜出尝试的分片, 无胜出尝试的分片直接跳过 |
| 每次最多处理调用方指定的批数 | `max_batches` 跨分片累计计数, `processed_batches ≤ max_batches` |
| 计入小计与清除该批正文一起生效 | 同一 `_reduce_one_batch` 事务里 UPDATE `reduced_at` + 清 `sites_json` + UPSERT `settlements` |
| 超时重试/重启后还能继续, 每批只计一次 | `reduced_at IS NULL` 作为闸门; 提交即原子生效, 重复/重放归约返回 0 |
| 查询列出尚未归约完的分片, 全部完成才返回总量 | `/settlement` 未完成时 `settlement=null` 且只列 pending 分片 |

## 测试与试跑

```bash
make test    # 26 个用例, 覆盖 app/ 98%
make trial   # 真起 uvicorn: 并发交卷 + 并发归约 + 归约中途 kill -9 后重启
```

- `tests/test_submission.py`: 开作业幂等/清单冲突、分批上传、原样重传回执、
  小计冲突回滚、批数冲突、胜出判定 (先到先得/不齐全不阻塞)。
- `tests/test_reduce.py`: 按批限额 (跨分片)、指定分片、未就绪分片、正文清除、
  落败正文丢弃、查询语义。
- `tests/test_concurrency.py`: 8 线程并发交卷只产生一个胜出尝试; 8 线程并发归约
  总量精确; 归约中途异常退出后继续; 重复 reduce; 新 Store 实例 (模拟重启) 续跑。
- `tests/test_api.py`: `/docs`、作业列表/详情、统一错误体、422。
- 追加的 `test_interleaved_submit_and_reduce_keep_totals_exact`: 交卷与归约
  交错并发, 最终总量精确。
- `scripts/trial_live.py`: 对真实 HTTP 服务做 8 路并发交卷竞争、6 路并发归约,
  并在归约第一轮后 `kill -9` 服务进程后重启, 断言站点总量精确且全部完成后再
  归约 `processed_batches == 0`。

最近一次试跑结果 (2026-11-22, 本机):

```
[1] 并发交卷: s-0 上 8 个尝试竞争 -> 200 的请求数 = 1 / 8, 其余 attempt_superseded
[2] 并发归约: 6 客户端 x max_batches=1 -> 第 1 轮处理 6 批, complete=False
[3] 归约中途 kill -9 服务进程, 重启继续
    第 2 轮处理 3 批, complete=True
[4] settlement = {'cdn-s-1': 42, 'cdn-s-2': 21, 'cdn-s0-a8': 70}   # 与期望一致
[5] 全部完成后再归约 -> processed_batches = 0
OK
```

## 目录

```
app/
  main.py     FastAPI 应用、路由、错误映射
  db.py       SQLite schema、归约状态机与事务
  models.py   Pydantic 请求/响应模型
tests/        单元 + 并发测试
scripts/
  trial_live.py  真实服务并发/中断试跑
Dockerfile, docker-compose.yml, Makefile, requirements*.txt
```

## 已知限制 / 待完成

- 单机单库。SQLite 的写事务已经串行化, 并发正确性没问题; 但多副本部署需要
  换成共享存储/外部数据库 (接口层与 `Store` 解耦, 替换成本低)。
- `/jobs` 目前接受任意分片清单, 不校验"确实存在于当天的日志分片" —— 这一步
  需要接入实际的日志清单来源。
- 未做鉴权、速率限制与指标导出 (Prometheus)。生产部署应在反向代理层补齐。
- 归约采用逐批小事务而不是"一批一次批量事务", 保证中断后粒度最细;
  若追求吞吐可加可选的批量提交 (会牺牲中断后已提交批数的精确性)。
- Docker 镜像以 root 运行以便写命名卷; 若使用 bind mount 需自行保证目录权限,
  也可改为非 root 并在 compose 中设置 `user:`。
- 未纳入 CI 流水线 (仓库内只有本地测试与试跑脚本)。
