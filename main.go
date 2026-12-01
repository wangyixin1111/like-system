// 高并发点赞系统 demo 入口。
//
// 启动后：
//   - HTTP 服务监听 :8080（点赞/取消/查计数/查是否已赞 + 探针 + /metrics）
//   - 后台消费者从 Redis Streams 读事件幂等落库 MySQL
//   - 后台定时对账，仅当消费者不落后时用 MySQL 修复 Redis
//   - 后台定时刷新 Stream 积压指标
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"

	"like-system/internal/api"
	"like-system/internal/config"
	"like-system/internal/consumer"
	"like-system/internal/metrics"
	"like-system/internal/ratelimit"
	"like-system/internal/reconcile"
	"like-system/internal/redisx"
	"like-system/internal/service"
	"like-system/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(1)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		PoolSize: cfg.RedisPoolSize,
	})
	rdb.AddHook(metrics.RedisHook{})

	db, err := gorm.Open(mysql.Open(cfg.MySQLDSN), &gorm.Config{})
	if err != nil {
		slog.Error("open mysql", "err", err)
		os.Exit(1)
	}
	sqlDB, err := db.DB()
	if err != nil {
		slog.Error("sql db", "err", err)
		os.Exit(1)
	}
	sqlDB.SetMaxOpenConns(50)
	sqlDB.SetMaxIdleConns(10)
	sqlDB.SetConnMaxLifetime(time.Hour)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	likeStore := redisx.NewLikeStore(rdb, cfg.StreamMaxLen)
	svc := service.NewLikeService(likeStore)
	mysqlStore := store.NewMySQLStore(db)

	limiter := ratelimit.New(cfg.RateLimitPerSec, cfg.RateLimitBurst, 10000)
	ready := func(ctx context.Context) error {
		if err := rdb.Ping(ctx).Err(); err != nil {
			return err
		}
		return sqlDB.PingContext(ctx)
	}
	h := api.NewHandler(svc, limiter, ready)

	// 后台：事件消费者（异步落库）+ 定时对账 + 指标刷新。
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); consumer.NewConsumer(rdb, mysqlStore).Run(ctx) }()
	go func() {
		defer wg.Done()
		reconcile.NewReconciler(mysqlStore, likeStore).Run(ctx, cfg.ReconcileInterval)
	}()
	go func() { defer wg.Done(); streamMetricsLoop(ctx, rdb) }()

	r := gin.New()
	r.Use(api.RequestID(), api.Metrics(), api.RequestLogger(), gin.Recovery())
	r.POST("/like", h.Like)
	r.POST("/unlike", h.Unlike)
	r.GET("/count/:objId", h.Count)
	r.GET("/liked", h.Liked)
	r.GET("/healthz", h.Healthz)
	r.GET("/readyz", h.Readyz)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: r}
	go func() {
		slog.Info("like-system listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("listen", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("http shutdown", "err", err)
	}

	// 等待后台 goroutine 优雅退出。
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-shutdownCtx.Done():
		slog.Warn("background shutdown timeout")
	}

	_ = rdb.Close()
	_ = sqlDB.Close()
	slog.Info("bye")
}

// streamMetricsLoop 定时刷新 Stream 长度与 pending 指标。
func streamMetricsLoop(ctx context.Context, rdb *redis.Client) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := rdb.XLen(ctx, redisx.EventsStream).Result(); err == nil {
				metrics.StreamLength.Set(float64(n))
			}
			groups, err := rdb.XInfoGroups(ctx, redisx.EventsStream).Result()
			if err != nil {
				continue
			}
			for _, g := range groups {
				if g.Name == redisx.ConsumerGroup {
					metrics.StreamPending.Set(float64(g.Pending))
				}
			}
		}
	}
}
