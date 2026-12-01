// Package metrics 暴露 Prometheus 指标，并提供一个统计 Redis 命令耗时的 Hook。
package metrics

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
)

var (
	// HTTPRequests HTTP 请求总数，按 method/path/status 分桶。
	HTTPRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "HTTP 请求总数。",
	}, []string{"method", "path", "status"})

	// HTTPDuration HTTP 请求耗时直方图。
	HTTPDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP 请求耗时（秒）。",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "path"})

	// LikeOps 点赞/取消操作次数，按 action(like/unlike) 与 result(ok/dup) 分桶。
	LikeOps = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "like_ops_total",
		Help: "点赞/取消操作次数。",
	}, []string{"action", "result"})

	// RedisDuration Redis 命令耗时直方图，按命令名分桶。
	RedisDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "redis_command_duration_seconds",
		Help:    "Redis 命令耗时（秒）。",
		Buckets: prometheus.DefBuckets,
	}, []string{"cmd"})

	// MySQLApplyDuration 事件落库耗时直方图。
	MySQLApplyDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "mysql_apply_duration_seconds",
		Help:    "MySQL 事件落库耗时（秒）。",
		Buckets: prometheus.DefBuckets,
	})

	// StreamPending Stream 待消费(pending)消息数。
	StreamPending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "stream_pending_total",
		Help: "Redis Stream 消费组 pending 消息数。",
	})

	// StreamLength Stream 长度。
	StreamLength = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "stream_length",
		Help: "Redis Stream 长度。",
	})

	// ConsumerProcessed 消费者已处理事件总数。
	ConsumerProcessed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "consumer_processed_total",
		Help: "消费者已处理并落库的事件总数。",
	})

	// ReconcileRuns 对账执行次数。
	ReconcileRuns = promauto.NewCounter(prometheus.CounterOpts{
		Name: "reconcile_runs_total",
		Help: "对账执行次数。",
	})

	// ReconcileFixed 对账修复 Redis 的次数。
	ReconcileFixed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "reconcile_fixed_total",
		Help: "对账修复 Redis 的次数。",
	})
)

// RedisHook 统计每个 Redis 命令的耗时，挂到 redis.Client 上即可。
type RedisHook struct{}

// DialHook 透传。
func (RedisHook) DialHook(next redis.DialHook) redis.DialHook { return next }

// ProcessPipelineHook 透传。
func (RedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// ProcessHook 统计单命令耗时。
func (RedisHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		start := time.Now()
		err := next(ctx, cmd)
		RedisDuration.WithLabelValues(cmd.Name()).Observe(time.Since(start).Seconds())
		return err
	}
}
