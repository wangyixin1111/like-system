// Package reconcile 定期用 MySQL 明细对账，修复 Redis 计数。
//
// 关键约束：对账的唯一职责是"Redis 数据丢失恢复"（Redis ← MySQL），且必须同时
// 重建 count 与 set。由于事件流是 Redis →（Stream 异步）→ MySQL，MySQL 落后于
// Redis 是常态；因此只有当消费者不落后（lag==0 且 pending==0）时才允许重建，
// 否则会用旧数据回滚 Redis 的最新状态。
package reconcile

import (
	"context"
	"log/slog"
	"time"

	"like-system/internal/metrics"
)

// RedisStore 是对账器依赖的 Redis 侧能力（窄接口，便于测试）。
type RedisStore interface {
	Count(ctx context.Context, objID int64) (int64, error)
	Rebuild(ctx context.Context, objID int64, userIDs []int64) error
	ConsumerBehind(ctx context.Context) (bool, error)
}

// DataStore 是对账器依赖的 MySQL 侧能力。
type DataStore interface {
	ListObjs(ctx context.Context) ([]int64, error)
	LikedUsersByObj(ctx context.Context, objID int64) ([]int64, error)
}

// Reconciler 对账器。
type Reconciler struct {
	store DataStore
	rdb   RedisStore
}

// NewReconciler 构造 Reconciler。
func NewReconciler(s DataStore, r RedisStore) *Reconciler {
	return &Reconciler{store: s, rdb: r}
}

// Run 周期性对账，直到 ctx 取消。
func (r *Reconciler) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.once(ctx); err != nil {
				slog.Error("reconcile failed", "err", err)
			}
		}
	}
}

// once 执行一轮对账。
func (r *Reconciler) once(ctx context.Context) error {
	metrics.ReconcileRuns.Inc()

	behind, err := r.rdb.ConsumerBehind(ctx)
	if err != nil {
		return err
	}
	if behind {
		slog.Debug("reconcile skipped: consumer behind")
		return nil
	}

	objs, err := r.store.ListObjs(ctx)
	if err != nil {
		return err
	}
	for _, objID := range objs {
		cur, err := r.rdb.Count(ctx, objID)
		if err != nil {
			return err
		}
		users, err := r.store.LikedUsersByObj(ctx, objID)
		if err != nil {
			return err
		}
		if cur == int64(len(users)) {
			continue
		}
		if err := r.rdb.Rebuild(ctx, objID, users); err != nil {
			return err
		}
		metrics.ReconcileFixed.Inc()
		slog.Warn("reconcile repaired redis", "obj", objID, "redis", cur, "mysql", len(users))
	}
	return nil
}
