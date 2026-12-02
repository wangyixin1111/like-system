# 高并发点赞系统设计文档

## 1. 背景与目标

点赞是典型的**写多读也多**的社交热路径：一条热门内容可能瞬间涌入大量点赞请求。要解决的四个问题：

| # | 问题 | 本质 |
|---|---|---|
| 1 | 超计数 | 并发下"读-改-写"竞态，`count = count + 1` 丢失更新 |
| 2 | 瞬时高 QPS 打穿数据库 | 每个请求都直连 MySQL，连接池/锁/磁盘成为瓶颈 |
| 3 | 点赞去重 | 同一用户对同一对象只能记一次 |
| 4 | 取消后数据一致性 | 取消赞后，计数、去重集合、落库数据三者必须一致 |

**总体思路**：用 **Redis 作为热路径的强一致实时源**（原子操作解决 1、3、4），用 **MySQL 作为最终一致的持久化源**（事件溯源 + 幂等 + 对账解决 2、4），中间用 **Redis Streams 作异步队列削峰**。

## 2. 架构

```
                       ┌─────────────────────────────────────────────┐
                       │                   API (Gin)                  │
                       │   POST /like  POST /unlike  GET /count  GET /liked
                       └───────┬──────────────┬───────────────────────┘
                               │ 原子 Lua     │ 读
                               ▼              ▼
                    ┌───────────────────────────────┐
                    │            Redis              │  ← 热路径强一致源
                    │  like:count:{objId}  (string) │     单机 10w+ QPS
                    │  like:set:{objId}    (set)    │
                    │  like:events         (stream) │  ← 充当 MQ
                    └───────┬───────────────────────┘
                            │ XADD 事件（异步，削峰）
                            ▼
                    ┌───────────────┐     幂等落库     ┌───────────────┐
                    │  Consumer     │ ───────────────▶ │    MySQL       │
                    │ (消费组兜底)   │                  │  like_log      │
                    └───────────────┘                  │  like_count    │
                                                       └───────────────┘
                                                              ▲
                                    Reconciler 定时对账 ───────┘
```

要点：**在线请求路径上完全没有 MySQL**。点赞/取消/查计数全部命中 Redis；MySQL 只在后台消费者和定时对账中出现。

## 3. 四个问题的解法

### 3.1 超计数 + 去重 + 取消一致性 → 原子 Lua

如果分两步做"先查是否点过、再自增"，并发下两个请求可能都读到"没点过"，各 +1，导致一次点赞被算两次（超计数）。同样，取消时"删集合再减计数"若非原子，也可能出现集合删了但计数没减（或反之）。

**解法**：把"去重判断 + 集合写入 + 计数变更"放进**一条 Lua 脚本**，由 Redis 单线程原子执行。

点赞（`SADD` 返回 1 表示首次，才 `INCR`）：
```lua
-- KEYS[1]=like:count:{objId}  KEYS[2]=like:set:{objId}  ARGV[1]=userId
local added = redis.call('SADD', KEYS[2], ARGV[1])
if added == 1 then
  redis.call('INCR', KEYS[1])
  return 1      -- 点赞成功
end
return 0         -- 已点过，幂等
```

取消（`SREM` 返回 1 表示确实存在，才 `DECR`，兜底防负）：
```lua
local removed = redis.call('SREM', KEYS[2], ARGV[1])
if removed == 1 then
  local c = redis.call('DECR', KEYS[1])
  if c < 0 then redis.call('SET', KEYS[1], 0) end
  return 1      -- 取消成功
end
return 0         -- 本来就没点，幂等
```

- **超计数**：`INCR/DECR` 原子自增减，无读改写竞态。
- **去重**：`SADD` 返回值天然判定首次；重复请求直接返回 0。
- **取消一致性**：`SREM+DECR` 同一条脚本，要么都成功要么都不成功。
- **核心不变式**：任意时刻 `like:count == SCARD(like:set)`，压测与对账都用它断言。

> 对应代码：`internal/redisx/lua.go`。

### 3.2 瞬时高 QPS 打穿数据库 → Redis 挡前面 + 异步落库

- 热路径只碰 Redis，MySQL 完全不参与在线请求。
- 每次成功点赞/取消，在**同一条 Lua 脚本内** `XADD like:events` 追加一条事件（O(1)），返回即完成——计数变更与事件投递原子绑定，杜绝"状态改了但事件丢了"的分歧。
- 后台消费者从 Stream 消费事件落库，把 MySQL 的写入压力从"请求峰值"削成"消费者节奏"，天然削峰填谷。

> 对应代码：`internal/redisx/lua.go`（原子改 + 原子投递事件）、`internal/consumer/consumer.go`（消费）。

### 3.3 取消后的数据一致性 → 事件溯源 + 幂等 + 对账

**取消不是"删掉那条点赞记录"，而是追加一条 `action=-1` 的事件**。这样 MySQL 里的计数永远等于 `SUM(action)`，天然自洽，重放、对账、审计都简单。

1. **事件溯源**：`like_log` 每条一行（+1/-1）。
2. **幂等消费**：事件带唯一 `event_id`，`like_log.event_id` 建 UNIQUE 索引；消费者重复消费（Stream 重试/重平衡）时 `INSERT IGNORE` 直接跳过，绝不重复计数。
3. **原子落库计数**：`INSERT ... AS new ON DUPLICATE KEY UPDATE like_count = like_count + new.like_count`，一条 SQL 完成 upsert 自增减（别名语法，规避 `VALUES()` 废弃告警）。
4. **对账兜底（积压门控 + 全量重建）**：定时任务**仅在消费者不落后时**（Stream `lag==0` 且 `pending==0`）才用 MySQL 明细重建 Redis 的 count 与 set；否则跳过。关键点：MySQL 落后于 Redis 是异步落库的**常态**，此时绝不能拿旧数据回滚 Redis。重建同时写 count 与 set，保证 `count==SCARD` 由构造成立。

> 对应代码：`internal/store/mysql.go`（幂等落库）、`internal/reconcile/reconcile.go`（对账）。

### 3.4 一致性模型结论

**主从结合**：
- Redis 是**强一致**的实时计数源 —— 读计数实时精确，用户体验强一致。
- MySQL 是**最终一致**的持久化源 —— 秒级延迟，靠幂等事件 + 对账保证最终收敛。

在线体验强一致、存储层高可用，二者用"幂等事件 + 对账"保证最终收敛。

## 4. 数据模型

### Redis
```
like:count:{objId}   string/int     总点赞数（强一致实时源）
like:set:{objId}     set<userId>    已点赞用户集合（去重 + SISMEMBER 反向查询）
like:events          Stream         点赞/取消事件（充当 MQ）
  field: event_id, user_id, obj_id, action(+1/-1), ts
```

### MySQL
```sql
like_count(obj_id PK, like_count, updated_at)          -- 聚合计数
like_log(id PK, event_id UNIQUE, user_id, obj_id, action, created_at)  -- 事件明细
```

## 5. 核心流程

**点赞**：
1. 执行点赞 Lua（SADD+INCR），返回 1/0。
2. 若返回 1，`XADD like:events`（action=+1）。
3. 消费者读事件 → `INSERT IGNORE like_log`（幂等）→ upsert `like_count +1`。

**取消赞**：同流程，Lua 用 SREM+DECR，事件 action=-1。

**查计数** `GET like:count:{objId}`；**查是否已赞** `SISMEMBER like:set:{objId}`。

**崩溃兜底**：消费者用消费组（`XREADGROUP`）+ `XACK`，启动时 `XAutoClaim` 认领 pending 消息重放，保证至少一次投递（配合幂等 = 恰好一次效果）。

## 6. 演进路径（生产化）

demo 保持最小依赖，以下按需替换：

| 维度 | demo | 生产 |
|---|---|---|
| MQ | Redis Streams | Kafka / RocketMQ（更强持久化、分区、回溯） |
| Redis | 单机 | Redis Cluster（按 objId 分片）或 Codis |
| 事件 ID | 纳秒时间戳 + 进程内自增 | 雪花算法 / UUID（多实例唯一） |
| 热门对象内存 | Set<userId> | Bitmap（`SETBIT`，用户 ID 连续整形）省内存；或 Set 分片 |
| 计数读 | 直读 Redis | 读路径加本地缓存（Caffeine/BigCache + 短 TTL），进一步压低 Redis 压力 |
| 落库 | 逐条 | 消费者批量聚合后批量写（微批 + 攒批） |
| 入口 | 无 | 网关限流 / 令牌桶，防单对象热点（局部缓存 + 熔断） |
| 去重扩展 | 精确 Set | 超大规模可加布隆过滤器前置过滤（有误判，Set 兜底确认） |

## 7. 与代码的对应关系

- `internal/redisx/lua.go` —— 3.1/3.2 的 Lua 原子操作（SADD+INCR+SREM+DECR+XADD 打包）、key 约定、对账重建脚本。
- `internal/service/like.go` —— 生成事件 ID 并透传给 redisx。
- `internal/store/mysql.go` —— 3.3 的幂等落库 + 对账查询（`LikedUsersByObj`）。
- `internal/consumer/consumer.go` —— Streams 消费 + 崩溃兜底（`XAutoClaim`）。
- `internal/reconcile/reconcile.go` —— 定时对账（积压门控 + 全量重建）。
- `internal/config` —— 集中配置与校验；`internal/metrics` —— Prometheus 指标；`internal/ratelimit` —— 每对象令牌桶限流。
- `internal/redisx/lua_test.go`、`internal/reconcile/reconcile_test.go`、`internal/store/mysql_test.go`、`internal/api/handler_test.go`、`stress/main.go` —— 验证不变式与关键路径。

## 8. 如何抗住大流量

### 8.1 已经做对的抗压机制

| 机制 | 作用 |
|---|---|
| 热路径零 MySQL | 点赞/取消/查计数只打 Redis，数据库完全退出在线请求 |
| Lua 原子性 | 去重 + 计数 + 投递事件一条脚本执行，单机 Redis 10w+ QPS |
| 异步削峰 | 事件 `XADD`（O(1)）即返回，落库压力从请求峰值摊平成消费者节奏 |
| 幂等 + 至少一次投递 | `XACK` + `XAutoClaim` 重放 + `INSERT IGNORE`，等效恰好一次 |

### 8.2 单实例架构的瓶颈（诚实清单）

1. **Redis 单机是唯一真实扩展点瓶颈**：在线请求全压在这一个 Redis 上。
2. **Redis Streams 不是真 MQ**：无分区、无回溯、无死信，积压会吃 Redis 内存（本次已用 `MAXLEN ~` 上限兜底）。
3. **`Set<userId>` 内存**：千万级点赞者的热门对象内存可观 → 生产改 Bitmap（见 §6）。
4. **单对象热点**：瞬时涌入会打穿 → 本次新增每对象令牌桶限流。
5. **单进程**：事件 ID 靠进程内自增，消费者是单点，尚不支持水平扩展。

### 8.3 本次企业级加固新增的能力

- **正确性**：对账器方向修正（不再回滚最新数据）、点赞/取消与投递原子化、入参校验。
- **可靠性**：优雅停机、`/healthz` `/readyz` 探针、Redis/MySQL 连接池上限。
- **可观测性**：`log/slog` 结构化日志 + 请求 ID；Prometheus 指标（QPS/延迟/Redis 耗时/Stream 积压/消费速率/对账次数），`/metrics` 暴露。
- **容量保护**：每对象令牌桶限流、Stream `MAXLEN` 裁剪。
- **可交付**：多阶段 Dockerfile（非 root）、docker-compose 一键起、可选 Prometheus（`--profile observability`）。
- **测试**：对账器（复现积压回滚 bug）、幂等落库、入参校验、原子 XADD 事件均有单测。

### 8.4 生产化演进（对应 §6）

上量时按 §6 的演进路径替换：Redis Streams → Kafka、单机 Redis → Redis Cluster（按 objId 分片）、Set → Bitmap、逐条落库 → 微批聚合、入口加网关限流/熔断、多实例（雪花 ID + 消费者竞争）。

### 8.5 压测结果（本机实测）

环境：Windows 11 + Docker Desktop(WSL2)、Redis 7 容器、MySQL 8.0 宿主机、Go 1.27；压测工具 `stress/httpbench`。

| 指标 | 结果 |
|---|---|
| Redis 单机裸吞吐（容器内 `redis-benchmark`） | SET ~12.7w req/s、GET ~11.8w req/s（p50 ~0.2ms） |
| 端到端 `POST /like`（100 并发 × 10s，跨 1000 对象） | ~8.3k QPS，P99 ~30ms |
| 端到端 `GET /count`（100 并发 × 10s） | ~10.9k QPS，P99 ~23ms |
| 混合流量 like:count=9:1（100 并发） | ~8.2k QPS，P99 ~30ms |
| 并发不变式（20w ops 直连压测） | `count == SCARD`，无超计数/负计数 |
| 异步落库最终一致（消费追平后抽样） | Redis 计数 == MySQL 聚合，100% 一致 |

> 端到端延迟主要来自 Docker Desktop(Windows) 的 Redis 端口经 WSL2 NAT 转发（单次往返约 8~10ms）；Go + Lua 热路径本身非瓶颈，生产环境用 Linux 原生 Redis 时为亚毫秒级。

复现：

```bash
docker compose up -d redis mysql && go run .
go run ./stress/httpbench -c 100 -d 10s -op like    # 写路径
go run ./stress/httpbench -c 100 -d 10s -op count   # 读路径
docker exec like-redis redis-benchmark -t set,get -n 200000 -q   # Redis 裸吞吐
```

