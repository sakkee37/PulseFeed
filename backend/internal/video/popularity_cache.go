package video

import (
	"context"
	"strconv"
	"time"

	rediscache "feedsystem_video_go/internal/middleware/redis"
)

// 更新视频流行度缓存
func UpdatePopularityCache(ctx context.Context, cache *rediscache.Client, id uint, change int64) {
	if cache == nil || id == 0 || change == 0 {
		return
	}

	_ = cache.Del(context.Background(), cache.Key("video:detail:id=%d", id))
	_ = cache.Del(context.Background(), cache.Key("video:entity:%d", id))

	now := time.Now().UTC().Truncate(time.Minute)
	windowKey := cache.Key("hot:video:1m:%s", now.Format("200601021504"))
	member := strconv.FormatUint(uint64(id), 10)

	opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	_ = cache.ZincrBy(opCtx, windowKey, member, float64(change))
	_ = cache.Expire(opCtx, windowKey, 2*time.Hour)
}

// BuildPopularitySnapshot aggregates the trailing 60 one-minute hot buckets
// into a frozen per-minute snapshot key with a 2-minute TTL for stable pagination.
func BuildPopularitySnapshot(ctx context.Context, cache *rediscache.Client, asOf time.Time) (string, error) {
	if cache == nil {
		return "", nil
	}
	asOf = asOf.UTC().Truncate(time.Minute)
	const win = 60
	keys := make([]string, 0, win)
	for i := 0; i < win; i++ {
		keys = append(keys, cache.Key("hot:video:1m:%s", asOf.Add(-time.Duration(i)*time.Minute).Format("200601021504")))
	}
	dest := cache.Key("hot:video:merge:1m:%s", asOf.Format("200601021504"))
	if err := cache.ZUnionStore(ctx, dest, keys, "SUM"); err != nil {
		return dest, err
	}
	_ = cache.Expire(ctx, dest, 2*time.Minute)
	return dest, nil
}
