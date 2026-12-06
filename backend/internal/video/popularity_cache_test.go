package video

import (
	"context"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestBuildPopularitySnapshotAggregates60MinuteWindow(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer mr.Close()

	cache := rediscache.NewClient(goredis.NewClient(&goredis.Options{Addr: mr.Addr()}), "v1:")
	defer cache.Close()

	ctx := context.Background()
	asOf := time.Date(2026, 12, 6, 15, 0, 0, 0, time.UTC)

	// Populate two buckets inside the 60-minute window and one expired bucket (61m ago).
	bucketNow := cache.Key("hot:video:1m:%s", asOf.Format("200601021504"))
	bucket30m := cache.Key("hot:video:1m:%s", asOf.Add(-30*time.Minute).Format("200601021504"))
	bucket61m := cache.Key("hot:video:1m:%s", asOf.Add(-61*time.Minute).Format("200601021504"))

	_ = cache.ZincrBy(ctx, bucketNow, "101", 3)
	_ = cache.ZincrBy(ctx, bucket30m, "101", 5)
	_ = cache.ZincrBy(ctx, bucket30m, "102", 6)
	_ = cache.ZincrBy(ctx, bucket61m, "102", 100) // outside 60m window, must be excluded

	dest, err := BuildPopularitySnapshot(ctx, cache, asOf)
	if err != nil {
		t.Fatalf("build snapshot: %v", err)
	}

	members, err := cache.ZRevRange(ctx, dest, 0, 10)
	if err != nil {
		t.Fatalf("zrevrange snapshot: %v", err)
	}
	if len(members) != 2 || members[0] != "101" || members[1] != "102" {
		t.Fatalf("expected order [101 102], got %v", members)
	}

	ttl := mr.TTL(dest)
	if ttl <= 0 || ttl > 2*time.Minute {
		t.Fatalf("expected snapshot ttl in (0, 2m], got %s", ttl)
	}
}
