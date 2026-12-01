// Package ratelimit 提供进程内按 key（对象 ID）的令牌桶限流，防单对象热点打穿。
//
// 语义是单实例的：多实例部署时应把限流上移到网关或独立限流服务。
package ratelimit

import (
	"sync"

	"golang.org/x/time/rate"
)

// Limiter 按 key 维护令牌桶，带简单 FIFO 逐出（先创建先淘汰），避免 key 无限增长。
type Limiter struct {
	mu       sync.Mutex
	limiters map[int64]*rate.Limiter
	order    []int64
	rate     rate.Limit
	burst    int
	max      int
}

// New 构造 Limiter。perSec 为每 key 每秒放行数，burst 为桶容量，max 为最多保留的 key 数。
func New(perSec float64, burst, max int) *Limiter {
	return &Limiter{
		limiters: make(map[int64]*rate.Limiter),
		rate:     rate.Limit(perSec),
		burst:    burst,
		max:      max,
	}
}

// Allow 判断 key 是否放行。
func (l *Limiter) Allow(key int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	lim, ok := l.limiters[key]
	if !ok {
		lim = rate.NewLimiter(l.rate, l.burst)
		l.limiters[key] = lim
		l.order = append(l.order, key)
		l.evictLocked()
	}
	return lim.Allow()
}

// evictLocked 在超出上限时淘汰最早创建的 key。调用方需持有锁。
func (l *Limiter) evictLocked() {
	for len(l.limiters) > l.max {
		oldest := l.order[0]
		l.order = l.order[1:]
		delete(l.limiters, oldest)
	}
}
