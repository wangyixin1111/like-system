# 点赞系统构造全解（面试备战版）

> 本文按"面试官会怎么问 → 你该怎么答"组织，覆盖每一个技术栈的**选型理由**、每一处设计的**为什么**、以及**踩坑与修复**。读完能完整复述整个系统的来龙去脉。

---

## 0. 一句话概括

这是一个**高并发点赞系统**：用 **Redis 原子 Lua 脚本**解决超计数与去重，用 **Redis Streams + 消费组**做异步削峰落库，用 **MySQL 事件溯源 + 幂等 + 积压门控对账**保证最终一致，并补齐了**可观测性、优雅停机、限流、探针**等企业级能力。

---

## 1. 项目要解决的四个难点

| # | 问题 | 本质 |
|---|---|---|
| 1 | 超计数 | 并发下"读-改-写"竞态，`count = count + 1` 丢失更新 |
| 2 | 瞬时高 QPS 打穿数据库 | 每个请求直连 MySQL，连接池/锁/磁盘成为瓶颈 |
| 3 | 点赞去重 | 同一用户对同一对象只能记一次 |
| 4 | 取消后数据一致性 | 取消赞后，计数、去重集合、落库数据三者必须一致 |

---

## 2. 技术栈选型与理由（逐项）

### 2.1 语言：Go

**为什么选 Go**：
- **并发模型**：goroutine + channel 天然适合高并发网络服务，一个 goroutine 只占几 KB 栈，可以轻松起十万级并发。
- **静态编译**：编译成单一二进制，部署简单（Docker 多阶段构建后可跑在极小的运行镜像里）。
- **标准库强**：`net/http`、`context`、`log/slog`（1.21+ 结构化日志）开箱即用，少依赖。
- **内存/GC 可控**：适合写延迟敏感的服务。

**对比**：Java/Spring 生态重、启动慢；Python 并发弱（GIL）；Node 单线程但回调地狱。Go 是"高并发网络服务"的默认优选。

### 2.2 Web 框架：Gin

**为什么选 Gin**：
- 高性能、基于 `httprouter`（基数树路由）。
- 中间件机制简洁（`r.Use(...)`），本次的 RequestID / Metrics / 日志中间件就是靠它挂载。
- 生态成熟、文档全。

**注意**：我用的是 `gin.New()` 而非 `gin.Default()`——因为 `Default()` 自带 Logger/Recovery，我要用自己的结构化日志中间件，只保留 `gin.Recovery()` 兜底 panic。

### 2.3 缓存/实时源：Redis

**为什么 Redis 是"强一致实时源"**：
- **单线程事件循环**：所有命令串行执行，天然没有"两个线程同时改一个 key"的竞态。
- **原子命令**：`INCR`/`DECR`/`SADD`/`SREM` 本身就是原子的，单机可达 10w+ QPS。
- 计数、去重集合、事件流三类数据都放 Redis，让**在线请求路径完全不碰 MySQL**。

### 2.4 原子性：Redis Lua（`EVAL`/`EVALSHA`）

**为什么用 Lua**：
- 单条命令是原子的，但"先 `SADD` 判断、再 `INCR`"是**两步**，并发下两个请求可能都读到"没点过"、各自 +1，导致一次点赞算两次。
- 把**多步操作打包进一条 Lua 脚本**，Redis 单线程执行整段脚本期间**不会穿插其他命令**，从而把"去重判断 + 集合写入 + 计数变更"变成**一个不可分割的原子操作**。

**关键点**：Lua 脚本的原子性来自 Redis 的单线程模型——执行脚本时，Redis 事件循环阻塞，其他客户端命令排队等待。

### 2.5 消息队列：Redis Streams（而非 Kafka/RocketMQ）

**为什么 demo 用 Streams**：
- Streams 是 Redis 5.0 引入的**追加日志**数据结构，自带**消费组（Consumer Group）**、**pending 列表（PEL）**、`XACK`、`XAUTOCLAIM`，具备 MQ 的核心能力。
- 不引入额外中间件，降低 demo 复杂度，方便本地一键起。

**为什么生产要换 Kafka**（诚实说明）：
- Streams 无分区、无强回溯、无死信队列；消息积压会占用 Redis 内存（与缓存抢内存）。
- Kafka 有分区并行、磁盘持久化、独立集群，能扛更大积压。见 §9 演进。

### 2.6 持久化：MySQL + GORM

**为什么 MySQL**：点赞记录需要**持久化**（重启不丢、可审计、可对账），MySQL 是关系型、事务、成熟。
**为什么 GORM 之上用原生 SQL**：幂等落库的 `INSERT IGNORE`、`ON DUPLICATE KEY UPDATE` 需要**精确控制 SQL**，GORM 的链式 API 反而绕。所以 `ApplyEvent` 里用 `tx.Exec` 原生 SQL 保证语义精确；GORM 只负责连接池、事务、结构体映射。

### 2.7 部署：Docker + docker-compose

- **多阶段构建**：build 阶段用 `golang:1.27-alpine` 编译，运行阶段用 `alpine`（几 MB），镜像极小、无编译链。
- **非 root 运行**：`USER app`，符合安全基线。
- **compose**：一键起 Redis + MySQL + app，`depends_on` + `healthcheck` 保证启动顺序（Redis/MySQL 就绪后才起 app）。

### 2.8 可观测性：Prometheus + `log/slog`

**为什么 Prometheus**：事实标准的指标体系（pull 模型、`/metrics`、Counter/Gauge/Histogram），配 Grafana 直接看板。
**为什么 `log/slog`**：Go 1.21 标准库结构化日志（JSON），零依赖，`slog.Info("http", "status", 200, ...)` 输出 key=value 结构化日志，便于采集检索。

---

## 3. 架构与数据流

```
               POST /like  POST /unlike  GET /count  GET /liked
                              │（在线热路径，只碰 Redis）
                              ▼
                    ┌────────────────────────┐
                    │         Redis          │ ← 强一致实时源（单机 10w+ QPS）
                    │  like:count:{obj}  str │
                    │  like:set:{obj}   set  │
                    │  like:events   stream  │ ← 充当 MQ
                    └───────┬────────────────┘
                            │ 事件已原子写入 Stream（SADD/INCR 与 XADD 同一脚本）
                            ▼
                    ┌──────────────┐ 幂等落库  ┌──────────────┐
                    │   Consumer   │ ────────▶ │    MySQL      │
                    │ (消费组+ACK)  │           │ like_log 明细 │
                    └──────────────┘           │ like_count 聚合│
                            ▲                        │
                            └──── Reconciler 定时对账 ┘
```

**一句话**：在线强一致（Redis）、离线最终一致（MySQL），中间用"幂等事件 + 积压门控对账"保证收敛。

---

## 4. 四个难点的解法（面试深度）

### 4.1 超计数 → 原子 Lua

```lua
-- 点赞：SADD 返回 1 表示首次，才 INCR
local added = redis.call('SADD', KEYS[2], ARGV[1])
if added == 1 then
  redis.call('INCR', KEYS[1])
  return 1   -- 成功
end
return 0     -- 已点过，幂等
```

- `INCR`/`DECR` 本身原子自增减，**没有读-改-写竞态**。
- 判重 + 计数在同一条脚本里，**不会出现"集合加了但计数没加"或反之**。

### 4.2 高 QPS 打穿 DB → 热路径零 MySQL + 异步削峰

- 在线请求**只碰 Redis**，MySQL 完全不参与。
- 每次操作**在 Lua 里** `XADD` 一条事件（O(1)）即返回，不等落库。
- 后台消费者按自己的节奏消费落库，把 MySQL 写入压力从"请求峰值"削成"消费者节奏"。

### 4.3 去重 → `SADD` 返回值

- `SADD` 返回 **1** 表示"元素是新加入的"，返回 **0** 表示"已存在"。
- 用这个返回值天然判定首次点赞，**不需要先 `SISMEMBER` 再判断**（那两步就不是原子的了）。

### 4.4 取消一致性 → 事件溯源 + 幂等 + 对账

- **取消不是删记录，而是追加一条 `action=-1` 的事件**。这样 MySQL 的 `SUM(action)` 永远等于计数，天然自洽、可重放、可审计。
- **幂等**：每条事件带唯一 `event_id`，`like_log.event_id` 建 UNIQUE 索引，重复消费 `INSERT IGNORE` 直接跳过。
- **对账**：见 §5.6。

---

## 5. 关键机制逐个拆解（每个都答"为什么"）

### 5.1 为什么"事件投递"也要放进 Lua（原子化）

**问题**：如果把点赞拆成"先 `store.Like`（改 Redis）→ 再 `publish`（单独 XADD）"两步，第二步失败时，Redis 里赞已生效，但事件丢了 → MySQL 永远不知道这次点赞 → **Redis 与 MySQL 永久分歧**。

**解法**：把 `XADD` 折叠进点赞/取消的 Lua 脚本，`SADD+INCR+XADD`（或 `SREM+DECR+XADD`）一条脚本原子执行。这样"计数变更"与"事件投递"要么都成功、要么都不发生。

> 这是我主动修掉的一个**真实隐患**（原 demo 是两步非原子的）。面试讲这个很加分。

### 5.2 为什么 `INSERT IGNORE` + UNIQUE(event_id)

- `INSERT IGNORE`：插入遇到唯一键冲突时不报错、影响 0 行。
- 用 `RowsAffected == 0` 判断"这条事件已处理过"，**跳过聚合计数更新**。
- 效果：同一个事件被消费多次（Stream 重试/重平衡），只计一次。

### 5.3 为什么 `ON DUPLICATE KEY UPDATE like_count = like_count + new.like_count`

- 聚合计数表的 upsert：主键 `obj_id` 已存在就自增减 `like_count`，不存在就插入。
- **一条 SQL 原子完成"读-改-写"**，避免"先查再改"的并发丢更新。
- 用 `AS new` 别名语法（`new.like_count`）替代已废弃的 `VALUES(like_count)`，规避 MySQL 8.0.20+ 的废弃告警。

### 5.4 为什么"消费组 + XACK + XAUTOCLAIM"= 恰好一次

- **至少一次投递**：`XREADGROUP` 读到消息后，消息进入该消费者的 **pending 列表（PEL）**；处理成功才 `XACK`。如果处理到一半崩溃没 ACK，消息仍在 PEL 里。
- **崩溃重放**：启动时用 `XAUTOCLAIM` 认领上一轮遗留的 pending 消息重新处理。
- **恰好一次效果**：因为落库是幂等的（§5.2），"至少一次投递 + 幂等处理" = **恰好一次语义**。

### 5.5 为什么 Stream 要 `MAXLEN ~` 裁剪

- Stream 是追加日志，不裁剪会**无限增长**，挤爆 Redis 内存。
- `XADD ... MAXLEN ~ N`：保留最近约 N 条，`~` 表示近似裁剪（性能更好，不必精确）。
- **关键保证**：Redis **不会裁剪仍在 PEL 里的 pending 消息**，所以不会误删还没 ACK 的事件。

### 5.6 为什么对账要"积压门控"（本项目最重要的修复）

**背景**：对账的职责是"Redis 数据丢失时用 MySQL 恢复"。但数据流是 **Redis →（异步）→ MySQL**，所以 **MySQL 落后于 Redis 是常态**。

**原 demo 的 bug**：对账无条件"用 MySQL 覆盖 Redis"，于是积压时（MySQL 落后）会把 Redis 的最新计数**回滚成过期值**，还会破坏 `count == SCARD` 不变式。

**修复**：
1. 用 `XINFO GROUPS` 读消费组的 `lag` 和 `pending`，**只有 `lag==0 && pending==0`（消费者已追平）才允许对账**；否则跳过。
2. 对账时**同时重建 count 和 set**（不是只改 count），从 `like_log` 算出净点赞用户列表：`SELECT user_id ... GROUP BY user_id HAVING SUM(action) > 0`，用一条 Rebuild 脚本 `DEL set` + `SADD` 全部成员 + `SET count`，保证 `count==SCARD` 由构造成立。

> 对应测试 `TestOnceSkipsWhenConsumerBehind` 专门复现并锁死这个 bug。

### 5.7 为什么限流用令牌桶（`golang.org/x/time/rate`）

- 令牌桶允许**突发**（burst 容量）但限制**平均速率**（rate），适合"防单对象热点打穿"。
- 按 `objId` 维护桶，`Allow()` 无锁开销极小（内部已有锁）。
- 桶数量有上限（FIFO 逐出），防止 objId 无限增长导致内存膨胀。
- **诚实边界**：这是进程内限流，多实例部署时每个实例各自计数，生产应上移到网关/独立限流服务。

### 5.8 为什么探针分 `/healthz` 和 `/readyz`

- **liveness（healthz）**：进程活着就 200，只用于"要不要重启"。
- **readiness（readyz）**：依赖（Redis `PING` + MySQL `Ping`）都通才 200，用于"要不要把流量打进这个实例"。
- 两者分离是 K8s 的标准实践：进程活着但依赖挂了 → 探针应让流量摘除而非重启进程。

### 5.9 为什么优雅停机要 WaitGroup + 超时

- `signal.NotifyContext` 捕获 SIGINT/SIGTERM。
- 先 `http.Server.Shutdown` 停止接收新请求、等在途请求完成（带超时）。
- 再用 `sync.WaitGroup` 等消费者/对账 goroutine 退出（它们看到 `ctx.Done()` 就返回）。
- 最后 `Close` Redis 客户端与 GORM 连接池。
- **为什么重要**：崩溃时未 ACK 的事件会留在 PEL，下次启动 `XAUTOCLAIM` 重放——优雅停机配合幂等落库，保证不丢不重。

### 5.10 为什么结构化日志要带 request_id

- 高并发下日志交错，request_id 能**串起同一次请求的所有日志**（中间件注入 + 透传 `X-Request-ID` 头）。
- `log/slog` 输出 JSON，直接进日志采集系统（ELK/Loki）。

---

## 6. 一致性模型（面试常问）

**主从结合**：
- **Redis = 强一致实时源**：读计数实时精确，在线体验强一致。
- **MySQL = 最终一致持久化源**：秒级延迟，靠"幂等事件 + 积压门控对账"保证最终收敛。

**核心不变式**：任意时刻 `like:count == SCARD(like:set)`（压测与对账都用它断言）。

---

## 7. 我踩过的坑 / 主动修的 bug（面试加分项）

| 坑 | 问题 | 修复 |
|---|---|---|
| 对账方向反了 | 用滞后的 MySQL 覆盖权威的 Redis，高并发下回滚最新数据 | 积压门控：`lag==0 && pending==0` 才允许对账，且重建 count+set |
| 投递非原子 | "改 Redis"和"发事件"两步分离，失败导致永久分歧 | XADD 折叠进 Lua，一条脚本原子完成 |
| `VALUES()` 废弃 | MySQL 8.0.20+ 打 deprecation 告警 | `AS new` 别名语法 |
| 无入参校验 | userId/objId 允许 0/负数 | handler 校验 `> 0` 返回 400 |
| 无优雅停机 | 强杀可能丢在途事件 | WaitGroup + Shutdown + 超时 + 关闭连接 |

> 面试时主动讲"我 review 自己代码时发现对账方向装反了"比单纯罗列功能更有说服力。

---

## 8. 可观测性怎么做（怎么证明系统健康）

- **指标**（`/metrics`）：QPS（`http_requests_total`）、延迟（`http_request_duration_seconds`）、点赞次数（`like_ops_total`）、Redis 耗时（`redis_command_duration_seconds`）、落库耗时（`mysql_apply_duration_seconds`）、**Stream 积压（`stream_pending_total`）**、消费速率（`consumer_processed_total`）、对账次数（`reconcile_*`）。
- **最重要的告警信号**：`stream_pending_total` 持续上涨 = 消费跟不上生产 = 需要扩容消费者/换 Kafka。
- **Redis 耗时 Hook**：实现 `redis.Hook` 的 `ProcessHook`，无侵入统计每条 Redis 命令耗时。
- **日志**：JSON 结构化 + request_id，能定位单请求全链路。

---

## 9. 单实例瓶颈与演进（面试"还能怎么优化"）

| 维度 | demo | 生产 |
|---|---|---|
| MQ | Redis Streams | Kafka/RocketMQ（分区、回溯、死信） |
| Redis | 单机 | Redis Cluster 按 objId 分片 |
| 事件 ID | 纳秒时间戳+进程内自增 | 雪花算法/UUID（多实例唯一） |
| 热门对象去重 | Set<userId> | Bitmap（`SETBIT`，用户 ID 连续时省内存） |
| 计数读 | 直读 Redis | 本地缓存（Caffeine/BigCache + 短 TTL） |
| 落库 | 逐条 | 消费者批量聚合后批量写（微批） |
| 入口 | 无 | 网关限流/令牌桶，热点对象局部缓存+熔断 |
| 限流 | 进程内 | 网关/独立限流服务 |

---

## 10. 高频面试问答速查

**Q：怎么防止同一用户重复点赞被重复计数？**
A：`SADD` 的返回值天然判定首次——返回 1 才 `INCR`，且二者在同一条 Lua 里原子执行。

**Q：为什么不用 MySQL 直接 `count=count+1`？**
A：并发下"读-改-写"会丢失更新（超计数）；且高 QPS 直连 MySQL 会打爆连接池。所以用 Redis 原子命令 + 异步落库。

**Q：取消点赞怎么保证计数和记录一致？**
A：不删记录，追加 `-1` 事件（事件溯源），`SUM(action)` 永远等于计数；幂等消费 + 对账兜底。

**Q：消费者崩溃会丢消息吗？**
A：不会。消息读到后进 pending，处理成功才 ACK；崩溃没 ACK 的消息，重启用 `XAUTOCLAIM` 认领重放；幂等落库保证不重复。

**Q：Redis 挂了（数据丢失）怎么办？**
A：对账器在确认消费者追平后，用 MySQL 的 `like_log` 明细重建 Redis 的 count 和 set。

**Q：对账为什么不能无条件覆盖？**
A：MySQL 异步落后于 Redis 是常态，无条件覆盖会把最新数据回滚；必须 `lag==0 && pending==0` 时才允许。

**Q：Stream 积压怎么办？**
A：监控 `stream_pending_total`，持续上涨说明消费跟不上；demo 阶段加大 `MAXLEN` 兜底，生产换 Kafka + 扩容消费者。

**Q：怎么保证幂等？**
A：`event_id` 唯一键 + `INSERT IGNORE`，`RowsAffected==0` 即已处理，跳过聚合更新。

---

## 11. 如何本地复现验证（面试可当场演示）

```bash
go test ./...                    # 单测：去重/防负/并发原子/对账门控/幂等
docker compose up -d --build     # 一键起 Redis+MySQL+app
curl -X POST localhost:8080/like -H 'Content-Type: application/json' -d '{"userId":1,"objId":100}'
curl localhost:8080/count/100
curl localhost:8080/metrics      # 看指标
go run ./stress -obj 100 -users 1000 -ops 200000 -workers 100   # 压测断言 count==SCARD
```
