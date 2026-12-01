// 并发压测：验证原子 Lua 下计数不超、不去重丢失、不为负。
//
// 用法（需先起 Redis）：
//
//	go run ./stress -obj 100 -users 1000 -ops 200000 -workers 100
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"like-system/internal/redisx"
)

func main() {
	var (
		objID   = flag.Int64("obj", 100, "对象 ID")
		users   = flag.Int64("users", 1000, "用户数量")
		ops     = flag.Int64("ops", 200000, "总操作数")
		workers = flag.Int("workers", 100, "并发 goroutine 数")
		addr    = flag.String("addr", "localhost:6379", "Redis 地址")
		maxlen  = flag.Int64("maxlen", 1000000, "事件流上限")
	)
	flag.Parse()

	rdb := redis.NewClient(&redis.Options{Addr: *addr})
	ctx := context.Background()
	store := redisx.NewLikeStore(rdb, *maxlen)

	// 清空该对象的旧数据
	if err := rdb.Del(ctx, redisx.CountKey(*objID), redisx.SetKey(*objID)).Err(); err != nil {
		log.Fatalf("del: %v", err)
	}

	start := time.Now()
	var wg sync.WaitGroup
	opsPerWorker := *ops / int64(*workers)
	var likedOps, unlikeOps, evtSeq atomic.Int64

	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewSource(time.Now().UnixNano()))
			for i := int64(0); i < opsPerWorker; i++ {
				uid := r.Int63n(*users)
				evtID := fmt.Sprintf("stress:%d:%d", *objID, evtSeq.Add(1))
				if r.Intn(2) == 0 {
					if ok, err := store.Like(ctx, *objID, uid, evtID); err == nil && ok {
						likedOps.Add(1)
					}
				} else {
					if ok, err := store.Unlike(ctx, *objID, uid, evtID); err == nil && ok {
						unlikeOps.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	count, err := store.Count(ctx, *objID)
	if err != nil {
		log.Fatalf("count: %v", err)
	}
	scard, err := store.SetCard(ctx, *objID)
	if err != nil {
		log.Fatalf("scard: %v", err)
	}

	fmt.Printf("elapsed=%s\n", elapsed)
	fmt.Printf("effective-like=%d  effective-unlike=%d\n", likedOps.Load(), unlikeOps.Load())
	fmt.Printf("redis like:count=%d  SCARD(like:set)=%d\n", count, scard)

	// 断言不变式
	if count != scard {
		log.Fatalf("FAIL: count(%d) != scard(%d) —— 计数与去重集合不一致（超计数/漏计数）", count, scard)
	}
	if count < 0 {
		log.Fatalf("FAIL: count=%d 为负", count)
	}
	if scard < 0 || scard > *users {
		log.Fatalf("FAIL: scard=%d 超出合法范围 [0,%d]", scard, *users)
	}
	fmt.Println("PASS: count == SCARD，无超计数，无负计数")
}
