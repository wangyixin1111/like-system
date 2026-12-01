// Package consumer 从 Redis Streams 消费点赞事件，幂等落库到 MySQL。
//
// 用消费组（XREADGROUP）+ ACK 实现"至少一次投递"；启动时用 XAutoClaim 认领
// 上一轮崩溃遗留的 pending 消息重放。配合 store 的幂等落库，等价于"恰好一次"。
package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"like-system/internal/metrics"
	"like-system/internal/model"
	"like-system/internal/redisx"
	"like-system/internal/store"
)

const (
	consumerName = "consumer-1"
	batchSize    = 100
)

// Consumer 消费事件并落库。
type Consumer struct {
	rdb   *redis.Client
	store *store.MySQLStore
}

// NewConsumer 构造 Consumer。
func NewConsumer(rdb *redis.Client, s *store.MySQLStore) *Consumer {
	return &Consumer{rdb: rdb, store: s}
}

// Run 阻塞消费，直到 ctx 取消。
func (c *Consumer) Run(ctx context.Context) {
	if err := c.ensureGroup(ctx); err != nil {
		slog.Error("create consumer group", "err", err)
	}
	c.recoverPending(ctx)

	for ctx.Err() == nil {
		c.readBatch(ctx)
	}
}

// ensureGroup 确保消费组存在（MkStream 在 stream 不存在时自动创建）。
func (c *Consumer) ensureGroup(ctx context.Context) error {
	err := c.rdb.XGroupCreateMkStream(ctx, redisx.EventsStream, redisx.ConsumerGroup, "$").Err()
	if err != nil && strings.Contains(err.Error(), "BUSYGROUP") {
		return nil // 组已存在
	}
	return err
}

// recoverPending 认领并重放上一轮崩溃遗留的 pending 消息（至少一次投递）。
func (c *Consumer) recoverPending(ctx context.Context) {
	start := "0-0"
	for {
		msgs, nextStart, err := c.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   redisx.EventsStream,
			Group:    redisx.ConsumerGroup,
			Consumer: consumerName,
			MinIdle:  0, // 单消费者场景，启动即认领所有 pending
			Start:    start,
			Count:    batchSize,
		}).Result()
		if err != nil {
			if err != redis.Nil {
				slog.Error("XAutoClaim", "err", err)
			}
			return
		}
		for _, m := range msgs {
			if err := c.handle(ctx, m); err != nil {
				slog.Error("recover", "id", m.ID, "err", err)
				continue
			}
			if err := c.rdb.XAck(ctx, redisx.EventsStream, redisx.ConsumerGroup, m.ID).Err(); err != nil {
				slog.Error("ack", "id", m.ID, "err", err)
			}
		}
		if nextStart == "0-0" || nextStart == "" {
			return
		}
		start = nextStart
	}
}

// readBatch 阻塞读取一批新消息（">"）并处理。
func (c *Consumer) readBatch(ctx context.Context) {
	streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    redisx.ConsumerGroup,
		Consumer: consumerName,
		Streams:  []string{redisx.EventsStream, ">"},
		Count:    batchSize,
		Block:    time.Second,
	}).Result()
	if err == redis.Nil {
		return // 超时无新消息
	}
	if err != nil {
		slog.Error("XReadGroup", "err", err)
		time.Sleep(time.Second)
		return
	}
	for _, st := range streams {
		for _, msg := range st.Messages {
			if err := c.handle(ctx, msg); err != nil {
				// 落库失败则不 ACK，交给 recoverPending 重放。
				slog.Error("handle", "id", msg.ID, "err", err)
				continue
			}
			if err := c.rdb.XAck(ctx, redisx.EventsStream, redisx.ConsumerGroup, msg.ID).Err(); err != nil {
				slog.Error("ack", "id", msg.ID, "err", err)
			}
		}
	}
}

// handle 解析并幂等落库一个事件。
func (c *Consumer) handle(ctx context.Context, msg redis.XMessage) error {
	e, err := parseEvent(msg.Values)
	if err != nil {
		return err
	}
	if err := c.store.ApplyEvent(ctx, e); err != nil {
		return err
	}
	metrics.ConsumerProcessed.Inc()
	return nil
}

// parseEvent 把 Stream 字段解析为 Event。字段值可能是 string 或 []byte，用 asString 归一。
func parseEvent(v map[string]interface{}) (model.Event, error) {
	userID, err := strconv.ParseInt(asString(v["user_id"]), 10, 64)
	if err != nil {
		return model.Event{}, fmt.Errorf("bad user_id: %w", err)
	}
	objID, err := strconv.ParseInt(asString(v["obj_id"]), 10, 64)
	if err != nil {
		return model.Event{}, fmt.Errorf("bad obj_id: %w", err)
	}
	action, err := strconv.ParseInt(asString(v["action"]), 10, 64)
	if err != nil {
		return model.Event{}, fmt.Errorf("bad action: %w", err)
	}
	return model.Event{
		EventID: asString(v["event_id"]),
		UserID:  userID,
		ObjID:   objID,
		Action:  model.Action(action),
	}, nil
}

func asString(v interface{}) string {
	switch s := v.(type) {
	case string:
		return s
	case []byte:
		return string(s)
	default:
		return fmt.Sprint(v)
	}
}
