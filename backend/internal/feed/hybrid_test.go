package feed

import (
	"context"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

type fakeFollowers struct {
	counts map[uint]int64
	lists  map[uint][]uint
}

func (f *fakeFollowers) CountFollowers(_ context.Context, vloggerID uint) (int64, error) {
	return f.counts[vloggerID], nil
}

func (f *fakeFollowers) GetFollowerIDs(_ context.Context, vloggerID uint, _ int) ([]uint, error) {
	return f.lists[vloggerID], nil
}

func TestIsBigVHysteresis(t *testing.T) {
	// Ordinary author promoted at >= 1000
	if IsBigV(999, false, 1000, 800) {
		t.Fatalf("expected 999 not promoted")
	}
	if !IsBigV(1000, false, 1000, 800) {
		t.Fatalf("expected 1000 promoted to Big-V")
	}
	// Big-V stays Big-V at 850 (hysteresis band) and demotes below 800
	if !IsBigV(850, true, 1000, 800) {
		t.Fatalf("expected Big-V at 850 to stay Big-V in hysteresis band")
	}
	if IsBigV(799, true, 1000, 800) {
		t.Fatalf("expected Big-V at 799 to demote")
	}
}

func TestFanoutPushForNormalAuthorAndPullForBigV(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer mr.Close()

	cache := rediscache.NewClient(goredis.NewClient(&goredis.Options{Addr: mr.Addr()}), "v1:")
	defer cache.Close()

	ctx := context.Background()
	graph := &fakeFollowers{
		counts: map[uint]int64{
			10: 2,    // normal author (< threshold 100)
			20: 5000, // Big-V (>= threshold 100)
		},
		lists: map[uint][]uint{
			10: {101, 102},
			20: {101, 102},
		},
	}

	fanout := NewFanoutService(cache, graph).WithThreshold(100)

	// 1) Normal author publishes video 1001 -> pushed to followers 101 & 102 + outbox 10
	mode, pushed, err := fanout.FanoutOnPublish(ctx, 10, 1001, 1700000001000)
	if err != nil {
		t.Fatalf("normal fanout: %v", err)
	}
	if mode != FanoutModePush || pushed != 2 {
		t.Fatalf("expected push to 2 followers, got mode=%s pushed=%d", mode, pushed)
	}

	// 2) Big-V publishes video 2001 -> written ONLY to Big-V outbox 20, NOT pushed to follower inboxes
	mode, pushed, err = fanout.FanoutOnPublish(ctx, 20, 2001, 1700000002000)
	if err != nil {
		t.Fatalf("bigv fanout: %v", err)
	}
	if mode != FanoutModePull || pushed != 0 {
		t.Fatalf("expected pull with 0 inbox writes, got mode=%s pushed=%d", mode, pushed)
	}

	// Verify follower 101 inbox has ONLY 1001, NOT 2001
	inbox101, _ := cache.ZRevRange(ctx, InboxKey(cache, 101), 0, 10)
	if len(inbox101) != 1 || inbox101[0] != "1001" {
		t.Fatalf("expected follower 101 inbox [1001], got %v", inbox101)
	}
	// Verify Big-V outbox 20 has 2001
	outbox20, _ := cache.ZRevRange(ctx, OutboxKey(cache, 20), 0, 10)
	if len(outbox20) != 1 || outbox20[0] != "2001" {
		t.Fatalf("expected big-V outbox [2001], got %v", outbox20)
	}

	// 3) Hybrid read for follower 101 merges inbox + Big-V outbox 20 in descending order [2001, 1001]
	entries, hasMore, cmds, err := FetchHybridFollowingEntries(ctx, cache, 101, []uint{20}, 0, 10)
	if err != nil {
		t.Fatalf("hybrid fetch: %v", err)
	}
	if cmds != 2 || hasMore || len(entries) != 2 || entries[0].VideoID != 2001 || entries[1].VideoID != 1001 {
		t.Fatalf("unexpected hybrid result: entries=%+v hasMore=%v cmds=%d", entries, hasMore, cmds)
	}
}

func TestMergeFeedsKWayDeduplicatesBigVTransitionAndExactHasMore(t *testing.T) {
	// Video 500 appears in BOTH inbox (pushed before promotion) and Big-V outbox (pulled after promotion).
	inbox := []FeedEntry{
		{VideoID: 500, CreateTimeMs: 5000},
		{VideoID: 300, CreateTimeMs: 3000},
		{VideoID: 100, CreateTimeMs: 1000},
	}
	bigV1 := []FeedEntry{
		{VideoID: 600, CreateTimeMs: 6000},
		{VideoID: 500, CreateTimeMs: 5000}, // duplicate overlap
		{VideoID: 200, CreateTimeMs: 2000},
	}
	bigV2 := []FeedEntry{
		{VideoID: 400, CreateTimeMs: 4000},
	}

	got, hasMore := MergeFeedsKWay([][]FeedEntry{inbox, bigV1, bigV2}, 4)
	if !hasMore {
		t.Fatalf("expected hasMore=true when 6 unique items exist and limit=4")
	}
	wantIDs := []uint{600, 500, 400, 300}
	if len(got) != len(wantIDs) {
		t.Fatalf("expected %d items, got %d", len(wantIDs), len(got))
	}
	for i, w := range wantIDs {
		if got[i].VideoID != w {
			t.Fatalf("index %d: expected video %d, got %d", i, w, got[i].VideoID)
		}
	}

	// Exact total count (6) with limit=6 -> hasMore must be false
	gotAll, hasMoreAll := MergeFeedsKWay([][]FeedEntry{inbox, bigV1, bigV2}, 6)
	if hasMoreAll || len(gotAll) != 6 {
		t.Fatalf("expected 6 items with hasMore=false, got len=%d hasMore=%v", len(gotAll), hasMoreAll)
	}
}

// TestHybridFollowingBenchmark compares Pure-Pull (53 Outbox reads) vs Push-Pull Hybrid
// (1 Inbox + 3 Big-V Outboxes = 4 reads) against a live local Redis server.
// Run with: RUN_REDIS_BENCH=1 go test -v -count=1 -run TestHybridFollowingBenchmark ./internal/feed
func TestHybridFollowingBenchmark(t *testing.T) {
	if os.Getenv("RUN_REDIS_BENCH") != "1" {
		t.Skip("set RUN_REDIS_BENCH=1 to run live Redis push-pull benchmark")
	}

	rdb := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:6379", PoolSize: 128})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("connect local redis failed: %v", err)
	}
	defer rdb.Close()

	prefix := fmt.Sprintf("bench:hybrid:%d:", time.Now().UnixNano())
	cache := rediscache.NewClient(rdb, prefix)

	const (
		viewerID      uint = 9999
		normalAuthors      = 50
		bigVAuthors        = 3
		videosEach         = 50
		pageLimit          = 20
		concurrency        = 50
		totalReqs          = 500
	)

	allAuthors := make([]uint, 0, normalAuthors+bigVAuthors)
	bigVIDs := make([]uint, 0, bigVAuthors)
	keysToClean := []string{InboxKey(cache, viewerID)}

	pipe := rdb.Pipeline()
	baseTs := int64(1700000000000)
	videoID := uint(1)

	for a := uint(1); a <= normalAuthors; a++ {
		allAuthors = append(allAuthors, a)
		outKey := OutboxKey(cache, a)
		keysToClean = append(keysToClean, outKey)
		for k := 0; k < videosEach; k++ {
			ts := baseTs + int64(k*1000) + int64(a)
			z := goredis.Z{Score: float64(ts), Member: strconv.FormatUint(uint64(videoID), 10)}
			pipe.ZAdd(ctx, outKey, z)
			pipe.ZAdd(ctx, InboxKey(cache, viewerID), z)
			videoID++
		}
		pipe.Expire(ctx, outKey, 5*time.Minute)
	}
	pipe.ZRemRangeByRank(ctx, InboxKey(cache, viewerID), 0, -501)
	pipe.Expire(ctx, InboxKey(cache, viewerID), 5*time.Minute)

	for b := uint(1001); b < 1001+bigVAuthors; b++ {
		allAuthors = append(allAuthors, b)
		bigVIDs = append(bigVIDs, b)
		outKey := OutboxKey(cache, b)
		keysToClean = append(keysToClean, outKey)
		for k := 0; k < videosEach; k++ {
			ts := baseTs + int64(k*1000) + int64(b)
			z := goredis.Z{Score: float64(ts), Member: strconv.FormatUint(uint64(videoID), 10)}
			pipe.ZAdd(ctx, outKey, z)
			videoID++
		}
		pipe.Expire(ctx, outKey, 5*time.Minute)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("seed hybrid benchmark data: %v", err)
	}
	defer func() { _ = rdb.Del(context.Background(), keysToClean...).Err() }()

	runMode := func(name string, fn func() (int, error)) {
		latencies := make([]time.Duration, totalReqs)
		var cmdsPerReq int
		sem := make(chan struct{}, concurrency)
		var wg sync.WaitGroup
		start := time.Now()
		for i := 0; i < totalReqs; i++ {
			wg.Add(1)
			sem <- struct{}{}
			go func(idx int) {
				defer wg.Done()
				defer func() { <-sem }()
				t0 := time.Now()
				c, err := fn()
				if err != nil {
					t.Errorf("%s error: %v", name, err)
				}
				if idx == 0 {
					cmdsPerReq = c
				}
				latencies[idx] = time.Since(t0)
			}(i)
		}
		wg.Wait()
		elapsed := time.Since(start)
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		p50 := float64(latencies[(totalReqs-1)*50/100].Microseconds()) / 1000.0
		p99 := float64(latencies[(totalReqs-1)*99/100].Microseconds()) / 1000.0
		qps := float64(totalReqs) / elapsed.Seconds()
		t.Logf("%-36s | QPS: %8.1f | P50: %6.2fms | P99: %6.2fms | 单请求Redis拉取路数: %d",
			name, qps, p50, p99, cmdsPerReq)
	}

	t.Logf("\n=== PulseFeed 关注流推拉结合压测（本地真实 Redis，关注 %d 普通作者 + %d 大V，%d 并发 %d 请求）===",
		normalAuthors, bigVAuthors, concurrency, totalReqs)

	// Pure Pull: pull all 53 author outboxes + 53-way merge
	runMode("1) 改造前：纯拉模式（拉全部53个Outbox）", func() (int, error) {
		p := cache.Pipeline()
		cmds := make([]*goredis.ZSliceCmd, len(allAuthors))
		for i, aid := range allAuthors {
			cmds[i] = p.ZRevRangeByScoreWithScores(ctx, OutboxKey(cache, aid), &goredis.ZRangeBy{
				Max: "+inf", Min: "-inf", Count: pageLimit + 1,
			})
		}
		if _, err := p.Exec(ctx); err != nil && err != goredis.Nil {
			return len(cmds), err
		}
		streams := make([][]FeedEntry, 0, len(cmds))
		for _, cmd := range cmds {
			zs, _ := cmd.Result()
			s := make([]FeedEntry, 0, len(zs))
			for _, z := range zs {
				id, _ := strconv.ParseUint(z.Member.(string), 10, 64)
				s = append(s, FeedEntry{VideoID: uint(id), CreateTimeMs: int64(z.Score)})
			}
			if len(s) > 0 {
				streams = append(streams, s)
			}
		}
		MergeFeedsKWay(streams, pageLimit)
		return len(cmds), nil
	})

	// Push-Pull Hybrid: pull 1 Inbox + 3 Big-V Outboxes + 4-way merge
	runMode("2) 改造后：推拉结合（1 Inbox + 3大V）", func() (int, error) {
		_, _, cmds, err := FetchHybridFollowingEntries(ctx, cache, viewerID, bigVIDs, 0, pageLimit)
		return cmds, err
	})
}
