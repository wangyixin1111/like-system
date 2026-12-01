package redisx

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestStore 用内存 Redis（miniredis）构造 LikeStore，无需外部依赖。
func newTestStore(t *testing.T) (*LikeStore, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return NewLikeStore(rdb, 1000), rdb
}

// 验证去重：重复点赞幂等，计数只加一次，且事件只投递一条。
func TestLikeDedup(t *testing.T) {
	s, rdb := newTestStore(t)
	ctx := context.Background()

	ok, err := s.Like(ctx, 1, 100, "e1")
	if err != nil || !ok {
		t.Fatalf("first like: ok=%v err=%v", ok, err)
	}
	ok, err = s.Like(ctx, 1, 100, "e2") // 重复点赞
	if err != nil || ok {
		t.Fatalf("second like should be idempotent: ok=%v err=%v", ok, err)
	}
	c, _ := s.Count(ctx, 1)
	if c != 1 {
		t.Fatalf("count=%d want 1", c)
	}
	// 事件只应投递一条（首次点赞）。
	if n, _ := rdb.XLen(ctx, EventsStream).Result(); n != 1 {
		t.Fatalf("stream length=%d want 1", n)
	}
}

// 验证取消：点过再取消归零，且反复取消不出现负数。
func TestUnlikeNoNegative(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	if ok, err := s.Unlike(ctx, 1, 100, "e0"); err != nil || ok {
		t.Fatalf("unlike before like: ok=%v err=%v", ok, err)
	}
	if _, err := s.Like(ctx, 1, 100, "e1"); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Unlike(ctx, 1, 100, "e2"); err != nil || !ok {
		t.Fatalf("unlike after like: ok=%v err=%v", ok, err)
	}
	if c, _ := s.Count(ctx, 1); c != 0 {
		t.Fatalf("count=%d want 0", c)
	}
	// 再取消一次，仍应为 0（防负数兜底）
	if _, err := s.Unlike(ctx, 1, 100, "e3"); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Count(ctx, 1); c != 0 {
		t.Fatalf("count=%d want 0 (no negative)", c)
	}
}

// 验证并发原子性：N 个用户并发点赞，计数必须精确等于 N（不超、不漏）。
func TestConcurrentAtomic(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	const objID = int64(7)
	const n = 500

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(uid int64) {
			defer wg.Done()
			_, _ = s.Like(ctx, objID, uid, fmt.Sprintf("e-%d", uid))
		}(int64(i))
	}
	wg.Wait()

	c, _ := s.Count(ctx, objID)
	card, _ := s.SetCard(ctx, objID)
	if c != n || card != n {
		t.Fatalf("count=%d card=%d want %d", c, card, n)
	}
}

// 验证并发下不变式始终成立：随机点赞/取消后 count == SCARD。
func TestConcurrentInvariant(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	const objID = int64(9)
	const users = 100
	const opsPerWorker = 200

	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				uid := (seed*31 + int64(i)) % users
				evt := fmt.Sprintf("e-%d-%d", seed, i)
				if i%2 == 0 {
					_, _ = s.Like(ctx, objID, uid, evt)
				} else {
					_, _ = s.Unlike(ctx, objID, uid, evt)
				}
			}
		}(int64(w))
	}
	wg.Wait()

	c, _ := s.Count(ctx, objID)
	card, _ := s.SetCard(ctx, objID)
	if c != card {
		t.Fatalf("invariant broken: count=%d card=%d", c, card)
	}
	if c < 0 {
		t.Fatalf("count negative: %d", c)
	}
}

// 验证 Rebuild：从点赞者列表重建后 count == SCARD 且数值正确。
func TestRebuild(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	if err := s.Rebuild(ctx, 5, []int64{10, 20, 30}); err != nil {
		t.Fatal(err)
	}
	c, _ := s.Count(ctx, 5)
	card, _ := s.SetCard(ctx, 5)
	if c != 3 || card != 3 {
		t.Fatalf("count=%d card=%d want 3", c, card)
	}
	// 重建空列表：归零。
	if err := s.Rebuild(ctx, 5, nil); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Count(ctx, 5); c != 0 {
		t.Fatalf("count=%d want 0", c)
	}
}
