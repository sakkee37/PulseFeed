package video

import (
	"context"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestShardedLikeCounterIncrReadAndDrain(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer mr.Close()

	cache := rediscache.NewClient(goredis.NewClient(&goredis.Options{Addr: mr.Addr()}), "v1:")
	defer cache.Close()

	counter := NewShardedLikeCounter(cache)
	ctx := context.Background()

	// 100 distinct accounts like video 888, 10 accounts unlike it -> net delta = +90
	for uid := uint(1); uid <= 100; uid++ {
		if err := counter.Incr(ctx, 888, uid, 1); err != nil {
			t.Fatalf("incr uid=%d: %v", uid, err)
		}
	}
	for uid := uint(1); uid <= 10; uid++ {
		if err := counter.Incr(ctx, 888, uid, -1); err != nil {
			t.Fatalf("decr uid=%d: %v", uid, err)
		}
	}

	got, err := counter.GetDelta(ctx, 888)
	if err != nil {
		t.Fatalf("get delta: %v", err)
	}
	if got != 90 {
		t.Fatalf("expected aggregated delta 90, got %d", got)
	}

	drained, err := counter.DrainDelta(ctx, 888)
	if err != nil {
		t.Fatalf("drain delta: %v", err)
	}
	if drained != 90 {
		t.Fatalf("expected drained delta 90, got %d", drained)
	}

	after, err := counter.GetDelta(ctx, 888)
	if err != nil {
		t.Fatalf("get delta after drain: %v", err)
	}
	if after != 0 {
		t.Fatalf("expected 0 after atomic drain, got %d", after)
	}
}

// TestShardedLikeCounterBenchmark measures 16-shard write throughput, aggregated MGET read latency,
// and DB write coalescing ratio against a live local Redis server.
// Run with: RUN_REDIS_BENCH=1 go test -v -count=1 -run TestShardedLikeCounterBenchmark ./internal/video
func TestShardedLikeCounterBenchmark(t *testing.T) {
	if os.Getenv("RUN_REDIS_BENCH") != "1" {
		t.Skip("set RUN_REDIS_BENCH=1 to run live Redis sharded counter benchmark")
	}

	rdb := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:6379", PoolSize: 128})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("connect local redis failed: %v", err)
	}
	defer rdb.Close()

	prefix := fmt.Sprintf("bench:shard:%d:", time.Now().UnixNano())
	cache := rediscache.NewClient(rdb, prefix)
	counter := NewShardedLikeCounter(cache)

	const (
		videoID     uint = 777
		concurrency      = 100
		totalWrites      = 1000
		totalReads       = 500
	)
	defer func() {
		_, _ = counter.DrainDelta(context.Background(), videoID)
	}()

	// 1) Concurrent 16-shard writes
	writeLat := make([]time.Duration, totalWrites)
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	startW := time.Now()
	for i := 0; i < totalWrites; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			t0 := time.Now()
			if err := counter.Incr(ctx, videoID, uint(idx+1), 1); err != nil {
				t.Errorf("shard incr err: %v", err)
			}
			writeLat[idx] = time.Since(t0)
		}(i)
	}
	wg.Wait()
	elapsedW := time.Since(startW)

	// 2) Concurrent 16-shard MGET aggregated reads
	readLat := make([]time.Duration, totalReads)
	startR := time.Now()
	for i := 0; i < totalReads; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			t0 := time.Now()
			val, err := counter.GetDelta(ctx, videoID)
			if err != nil || val != totalWrites {
				t.Errorf("shard read err=%v val=%d", err, val)
			}
			readLat[idx] = time.Since(t0)
		}(i)
	}
	wg.Wait()
	elapsedR := time.Since(startR)

	// 3) Atomic DrainDelta -> coalesces all 1,000 writes into 1 MySQL UPDATE
	drained, err := counter.DrainDelta(ctx, videoID)
	if err != nil || drained != totalWrites {
		t.Fatalf("drain expected %d, got %d (err=%v)", totalWrites, drained, err)
	}

	sort.Slice(writeLat, func(i, j int) bool { return writeLat[i] < writeLat[j] })
	sort.Slice(readLat, func(i, j int) bool { return readLat[i] < readLat[j] })
	wP99 := float64(writeLat[(totalWrites-1)*99/100].Microseconds()) / 1000.0
	rP99 := float64(readLat[(totalReads-1)*99/100].Microseconds()) / 1000.0

	t.Logf("\n=== PulseFeed 爆款点赞 16 分片计数压测（本地真实 Redis，%d 并发）===", concurrency)
	t.Logf("16分片并发写 (%d次)   | QPS: %8.1f | P99: %6.2fms | 合并刷库: %d 次写 -> 1 次 MySQL UPDATE (DB写减少 99.9%%)",
		totalWrites, float64(totalWrites)/elapsedW.Seconds(), wP99, drained)
	t.Logf("16分片MGET聚合读(%d次) | QPS: %8.1f | P99: %6.2fms",
		totalReads, float64(totalReads)/elapsedR.Seconds(), rP99)
}
