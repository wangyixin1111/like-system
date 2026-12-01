# 高并发点赞系统（企业级加固实现）

用 Go + Redis + MySQL + Redis Streams 演示高并发点赞的四个核心难点与解法，并补齐企业级可用性所需的可观测性、可靠性与部署能力：

1. **超计数** —— Redis 原子 Lua 脚本（`SADD+INCR` 打包执行）
2. **瞬时高 QPS 打穿数据库** —— 热路径只走 Redis，事件经 Stream 异步落库
3. **点赞去重** —— Redis Set + `SADD` 返回值天然判定首次
4. **取消后数据一致性** —— `SREM+DECR` 原子化 + 事件溯源 + 幂等消费 + 积压门控对账
5. **企业级能力** —— 结构化日志、Prometheus 指标、探针、优雅停机、每对象限流、Docker 部署

详细设计见 [`DESIGN.md`](./DESIGN.md)；**构造过程与选型理由**见 [`docs/construction-guide.md`](./docs/construction-guide.md)；Agent 系统性能优化见 [`docs/agent-optimization.md`](./docs/agent-optimization.md)。

## 目录结构

```
like-system/
├── DESIGN.md                 # 设计文档（原理 + 抗大流量 + 演进路径）
├── docs/agent-optimization.md# Agent 系统性能优化
├── README.md
├── go.mod / go.sum
├── Dockerfile                # 多阶段构建（非 root）
├── docker-compose.yml        # Redis + MySQL + app（可选 Prometheus）
├── prometheus.yml            # Prometheus 抓取配置
├── init.sql                  # MySQL 建表
├── Makefile
├── main.go                   # 入口：路由 + 消费者 + 对账 + 指标
├── internal/
│   ├── config/               # 环境变量配置与校验
│   ├── metrics/              # Prometheus 指标 + Redis Hook
│   ├── ratelimit/            # 每对象令牌桶限流
│   ├── model/                # Event / Action 类型
│   ├── redisx/               # 原子 Lua（含 XADD）+ key 约定
│   ├── service/              # 业务编排（生成事件 ID）
│   ├── consumer/             # Streams 幂等消费者
│   ├── store/                # MySQL 幂等落库 + 对账查询
│   ├── reconcile/            # 积压门控对账
│   └── api/                  # HTTP 接口 + 中间件
└── stress/                   # 并发压测
```

## 快速开始

> 需要 Go 1.26+ 和 Docker。

```bash
# 1. 拉依赖
go mod tidy

# 2. 一键起 Redis + MySQL + app（首次自动建表）
docker compose up -d --build

# 3. 冒烟
curl -X POST localhost:8080/like   -H 'Content-Type: application/json' -d '{"userId":1,"objId":100}'
curl -X POST localhost:8080/unlike -H 'Content-Type: application/json' -d '{"userId":1,"objId":100}'
curl localhost:8080/count/100
curl 'localhost:8080/liked?userId=1&objId=100'
```

本地直接跑（不依赖 Docker 构建 app，仅需 Redis/MySQL 在跑）：

```bash
docker compose up -d redis mysql
go run .
```

## 环境变量（均有默认值）

| 变量 | 默认值 | 说明 |
|---|---|---|
| `HTTP_ADDR` | `:8080` | HTTP 监听地址 |
| `REDIS_ADDR` | `localhost:6379` | Redis 地址 |
| `MYSQL_DSN` | `root:root@tcp(localhost:3306)/like_system?...` | MySQL DSN |
| `REDIS_POOL_SIZE` | `100` | Redis 连接池 |
| `STREAM_MAXLEN` | `100000` | 事件流上限（`MAXLEN ~` 近似裁剪） |
| `RECONCILE_INTERVAL` | `30s` | 对账周期 |
| `RATE_LIMIT_PER_SEC` | `1000` | 每对象每秒放行数 |
| `RATE_LIMIT_BURST` | `2000` | 每对象令牌桶容量 |
| `SHUTDOWN_TIMEOUT` | `10s` | 优雅停机超时 |

## 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/like` | 点赞 `{"userId":1,"objId":100}` |
| `POST` | `/unlike` | 取消点赞 |
| `GET` | `/count/:objId` | 查计数 |
| `GET` | `/liked?userId=&objId=` | 查是否已赞 |
| `GET` | `/healthz` | 存活探针 |
| `GET` | `/readyz` | 就绪探针（Redis+MySQL 均通才 200） |
| `GET` | `/metrics` | Prometheus 指标 |

## 可观测性

结构化日志（JSON，含 `request_id`）打到 stdout；`/metrics` 暴露以下关键指标：

- `http_requests_total` / `http_request_duration_seconds` — QPS 与延迟
- `like_ops_total{action,result}` — 点赞/取消次数（ok/dup）
- `redis_command_duration_seconds` — Redis 命令耗时
- `mysql_apply_duration_seconds` — 落库耗时
- `stream_pending_total` / `stream_length` — Stream 积压（**消费跟不上时此值会涨，是最重要的告警信号**）
- `consumer_processed_total` — 消费速率
- `reconcile_runs_total` / `reconcile_fixed_total` — 对账执行/修复次数

起 Prometheus 抓取（可选 profile）：

```bash
docker compose --profile observability up -d prometheus
# 打开 http://localhost:9090
```

## 验证

```bash
# 单元测试（去重/防负数/并发原子性/对账门控/幂等落库/入参校验）
go test ./...

# 静态检查
go vet ./...

# 并发压测（断言 count == SCARD，无超计数）
go run ./stress -obj 100 -users 1000 -ops 200000 -workers 100
```

压测结束后等消费者落库（几秒），再用一条 SQL 对账：

```sql
SELECT obj_id, SUM(action) AS mysql_total FROM like_log GROUP BY obj_id;
-- 应与 Redis 的 GET like:count:100 一致
```

### 对账与崩溃兜底验证

- **Redis 数据丢失恢复**：手动 `DEL like:count:<obj>` 和 `like:set:<obj>`，等一个 `RECONCILE_INTERVAL`，观察 Redis 的 count+set 从 MySQL 明细重建、`count==SCARD`。
- **积压不误改**：压测期间观察 `stream_pending_total`，确认消费追平后 `like:count` 从未被对账回滚。
- **崩溃重放**：`docker compose stop app` 后再 `start`，验证 `XAutoClaim` 认领 pending、事件幂等落库（不重复计数）。

## 已知边界（单实例）

本实现是**加固后的单实例**：在线热路径依赖单个 Redis，事件 ID 靠进程内自增（多实例需雪花/UUID），限流为进程内语义（多实例需上移网关）。生产化演进见 [`DESIGN.md` §6](./DESIGN.md)。
