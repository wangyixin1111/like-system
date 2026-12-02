// 端到端 HTTP 压测：测 /like /unlike /count 的真实 QPS 与 P50/P90/P99 延迟。
//
// 用法（需先启动 like-system，见 README）：
//
//	go run ./stress/httpbench -url http://localhost:8080 -c 100 -d 10s -op like
//
// 说明：压测跨多个对象（默认 1000），避免触发每对象令牌桶限流，测的是系统聚合吞吐。
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	var (
		base    = flag.String("url", "http://localhost:8080", "服务地址")
		conc    = flag.Int("c", 100, "并发连接数")
		dur     = flag.Duration("d", 10*time.Second, "压测时长")
		objects = flag.Int("objects", 1000, "对象(objId)数量")
		users   = flag.Int("users", 100000, "用户(userId)数量")
		op      = flag.String("op", "like", "like|unlike|count|mixed")
	)
	flag.Parse()

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConnsPerHost: *conc,
			MaxIdleConns:        *conc,
		},
	}

	var (
		total atomic.Int64
		okCnt atomic.Int64
		errCnt atomic.Int64
	)

	// 每个 worker 独立收集延迟，避免共享锁污染压测结果。
	lats := make([][]int64, *conc)

	stop := make(chan struct{})
	var wg sync.WaitGroup

	start := time.Now()
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			buf := make([]int64, 0, 8192)
			for {
				select {
				case <-stop:
					lats[worker] = buf
					return
				default:
				}
				lat, ok := doOne(client, *base, *op, *objects, *users)
				total.Add(1)
				if ok {
					okCnt.Add(1)
					buf = append(buf, lat)
				} else {
					errCnt.Add(1)
				}
			}
		}(w)
	}

	time.Sleep(*dur)
	close(stop)
	wg.Wait()
	elapsed := time.Since(start)

	var all []int64
	for _, b := range lats {
		all = append(all, b...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })

	pct := func(p float64) float64 {
		if len(all) == 0 {
			return 0
		}
		return float64(all[int(p*float64(len(all)-1))]) / 1000.0 // μs -> ms
	}

	fmt.Println("=== like-system 端到端 HTTP 压测 ===")
	fmt.Printf("op=%s  并发=%d  时长=%s  对象=%d  用户=%d\n", *op, *conc, *dur, *objects, *users)
	fmt.Printf("总请求=%d  成功=%d  失败=%d\n", total.Load(), okCnt.Load(), errCnt.Load())
	fmt.Printf("QPS=%.0f\n", float64(total.Load())/elapsed.Seconds())
	fmt.Printf("P50=%.3fms  P90=%.3fms  P99=%.3fms\n", pct(0.5), pct(0.9), pct(0.99))
}

func doOne(client *http.Client, base, op string, objects, users int) (int64, bool) {
	objID := rand.Int64N(int64(objects)) + 1
	userID := rand.Int64N(int64(users)) + 1

	var req *http.Request
	switch op {
	case "count":
		r, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/count/%d", base, objID), nil)
		req = r
	case "unlike":
		body := fmt.Sprintf(`{"userId":%d,"objId":%d}`, userID, objID)
		r, _ := http.NewRequest(http.MethodPost, base+"/unlike", bytes.NewBufferString(body))
		r.Header.Set("Content-Type", "application/json")
		req = r
	case "mixed":
		// 90% 点赞写 + 10% 计数读，近似真实读多写多混合流量
		if rand.Int64N(10) == 0 {
			r, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/count/%d", base, objID), nil)
			req = r
		} else {
			body := fmt.Sprintf(`{"userId":%d,"objId":%d}`, userID, objID)
			r, _ := http.NewRequest(http.MethodPost, base+"/like", bytes.NewBufferString(body))
			r.Header.Set("Content-Type", "application/json")
			req = r
		}
	default: // like
		body := fmt.Sprintf(`{"userId":%d,"objId":%d}`, userID, objID)
		r, _ := http.NewRequest(http.MethodPost, base+"/like", bytes.NewBufferString(body))
		r.Header.Set("Content-Type", "application/json")
		req = r
	}

	t0 := time.Now()
	resp, err := client.Do(req)
	lat := time.Since(t0).Microseconds()
	if err != nil {
		return lat, false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body) // 读完 body 以复用连接
	return lat, resp.StatusCode >= 200 && resp.StatusCode < 300
}
