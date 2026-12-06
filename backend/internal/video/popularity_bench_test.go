package video

import (
	"context"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

type benchStats struct {
	name            string
	totalReqs       int
	concurrency     int
	elapsed         time.Duration
	qps             float64
	avgMs           float64
	p50Ms           float64
	p95Ms           float64
	p99Ms           float64
	unionStoreCalls int64
}

func calcStats(name string, concurrency int, elapsed time.Duration, latencies []time.Duration, unionCalls int64) benchStats {
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	var sum time.Duration
	for _, d := range latencies {
		sum += d
	}
	n := len(latencies)
	pct := func(p float64) float64 {
		if n == 0 {
			return 0
		}
		idx := int(float64(n-1) * p)
		return float64(latencies[idx].Microseconds()) / 1000.0
	}
	return benchStats{
		name:            name,
		totalReqs:       n,
		concurrency:     concurrency,
		elapsed:         elapsed,
		qps:             float64(n) / elapsed.Seconds(),
		avgMs:           float64(sum.Microseconds()) / float64(n) / 1000.0,
		p50Ms:           pct(0.50),
		p95Ms:           pct(0.95),
		p99Ms:           pct(0.99),
		unionStoreCalls: unionCalls,
	}
}

// TestPopularityHotlistBenchmark compares before/after hotlist minute-boundary
// concurrency against a live local Redis server.
// Run with: RUN_REDIS_BENCH=1 go test -v -run TestPopularityHotlistBenchmark ./internal/video
func TestPopularityHotlistBenchmark(t *testing.T) {
	if os.Getenv("RUN_REDIS_BENCH") != "1" {
		t.Skip("set RUN_REDIS_BENCH=1 to run live Redis concurrency benchmark")
	}

	rdb := goredis.NewClient(&goredis.Options{
		Addr:     "127.0.0.1:6379",
		PoolSize: 128,
	})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("connect local redis 127.0.0.1:6379 failed: %v", err)
	}
	defer rdb.Close()

	prefix := fmt.Sprintf("bench:pulsefeed:%d:", time.Now().UnixNano())
	cache := rediscache.NewClient(rdb, prefix)
	asOf := time.Date(2026, 12, 6, 15, 0, 0, 0, time.UTC)

	// Seed 60 one-minute buckets x 300 video IDs each (18,000 ZSet entries).
	const win = 60
	const itemsPerBucket = 300
	bucketKeys := make([]string, 0, win)
	pipe := rdb.Pipeline()
	for i := 0; i < win; i++ {
		key := cache.Key("hot:video:1m:%s", asOf.Add(-time.Duration(i)*time.Minute).Format("200601021504"))
		bucketKeys = append(bucketKeys, key)
		members := make([]goredis.Z, 0, itemsPerBucket)
		for v := 1; v <= itemsPerBucket; v++ {
			members = append(members, goredis.Z{
				Score:  float64((v*7+i)%50 + 1),
				Member: strconv.Itoa(v),
			})
		}
		pipe.ZAdd(ctx, key, members...)
		pipe.Expire(ctx, key, 5*time.Minute)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("seed 60 buckets: %v", err)
	}
	dest := cache.Key("hot:video:merge:1m:%s", asOf.Format("200601021504"))

	// Clean up all benchmark keys on exit.
	defer func() {
		delKeys := append([]string{dest}, bucketKeys...)
		_ = rdb.Del(context.Background(), delKeys...).Err()
	}()

	const concurrency = 100
	const waves = 5 // 5 minute-boundary cold waves x 100 concurrent requests = 500 requests

	// Mode 1: Baseline (unlocked online ZUnionStore on every cache miss).
	runUnlocked := func() benchStats {
		var unionCalls int64
		latencies := make([]time.Duration, 0, concurrency*waves)
		startAll := time.Now()
		for w := 0; w < waves; w++ {
			_ = rdb.Del(ctx, dest).Err()
			var wg sync.WaitGroup
			waveLat := make([]time.Duration, concurrency)
			startBarrier := make(chan struct{})
			for i := 0; i < concurrency; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-startBarrier
					t0 := time.Now()
					exists, _ := cache.Exists(ctx, dest)
					if !exists {
						atomic.AddInt64(&unionCalls, 1)
						_, _ = BuildPopularitySnapshot(ctx, cache, asOf)
					}
					_, _ = cache.ZRevRange(ctx, dest, 0, 10)
					waveLat[idx] = time.Since(t0)
				}(i)
			}
			close(startBarrier)
			wg.Wait()
			latencies = append(latencies, waveLat...)
		}
		return calcStats("1) 改造前：无锁在线 ZUnionStore（惊群）", concurrency, time.Since(startAll), latencies, unionCalls)
	}

	// Mode 2: Singleflight + Double Check fallback on cold minute boundary.
	runSingleflight := func() benchStats {
		var unionCalls int64
		var sf singleflight.Group
		latencies := make([]time.Duration, 0, concurrency*waves)
		startAll := time.Now()
		for w := 0; w < waves; w++ {
			_ = rdb.Del(ctx, dest).Err()
			var wg sync.WaitGroup
			waveLat := make([]time.Duration, concurrency)
			startBarrier := make(chan struct{})
			for i := 0; i < concurrency; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-startBarrier
					t0 := time.Now()
					exists, _ := cache.Exists(ctx, dest)
					if !exists {
						_, _, _ = sf.Do(dest, func() (interface{}, error) {
							if ok, _ := cache.Exists(ctx, dest); ok {
								return nil, nil
							}
							atomic.AddInt64(&unionCalls, 1)
							return BuildPopularitySnapshot(ctx, cache, asOf)
						})
					}
					_, _ = cache.ZRevRange(ctx, dest, 0, 10)
					waveLat[idx] = time.Since(t0)
				}(i)
			}
			close(startBarrier)
			wg.Wait()
			latencies = append(latencies, waveLat...)
		}
		return calcStats("2) 改造中：singleflight + Double Check 兜底", concurrency, time.Since(startAll), latencies, unionCalls)
	}

	// Mode 3: Background pre-aggregator already populated snapshot (steady state).
	runPreAggregated := func() benchStats {
		var unionCalls int64
		_, _ = BuildPopularitySnapshot(ctx, cache, asOf)
		latencies := make([]time.Duration, 0, concurrency*waves)
		startAll := time.Now()
		for w := 0; w < waves; w++ {
			var wg sync.WaitGroup
			waveLat := make([]time.Duration, concurrency)
			startBarrier := make(chan struct{})
			for i := 0; i < concurrency; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-startBarrier
					t0 := time.Now()
					exists, _ := cache.Exists(ctx, dest)
					if !exists {
						atomic.AddInt64(&unionCalls, 1)
						_, _ = BuildPopularitySnapshot(ctx, cache, asOf)
					}
					_, _ = cache.ZRevRange(ctx, dest, 0, 10)
					waveLat[idx] = time.Since(t0)
				}(i)
			}
			close(startBarrier)
			wg.Wait()
			latencies = append(latencies, waveLat...)
		}
		return calcStats("3) 改造后：Worker 后台预聚合命中（常态）", concurrency, time.Since(startAll), latencies, unionCalls)
	}

	results := []benchStats{
		runUnlocked(),
		runSingleflight(),
		runPreAggregated(),
	}

	t.Logf("\n=== PulseFeed 热榜 60 桶聚合压测报告（本地真实 Redis，60桶×300条=18000条目，%d并发×%d波=%d请求）===",
		concurrency, waves, concurrency*waves)
	for _, r := range results {
		t.Logf("%-38s | QPS: %8.1f | Avg: %6.2fms | P50: %6.2fms | P95: %6.2fms | P99: %6.2fms | 在线ZUnionStore次数: %d",
			r.name, r.qps, r.avgMs, r.p50Ms, r.p95Ms, r.p99Ms, r.unionStoreCalls)
	}
}
