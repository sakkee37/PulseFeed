package video

import (
	"context"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	// LikeCounterShardCount splits hot video like increments across 16 Redis shard keys
	// to avoid single-key hot-spot contention and coalesce DB row-lock updates.
	LikeCounterShardCount = 16
	likeShardTTL          = 2 * time.Hour
)

// ShardedLikeCounter distributes high-concurrency like delta writes across 16 Redis shards
// and supports aggregated reads + atomic batch flush back to MySQL.
type ShardedLikeCounter struct {
	cache  *rediscache.Client
	shards int
}

func NewShardedLikeCounter(cache *rediscache.Client) *ShardedLikeCounter {
	return &ShardedLikeCounter{
		cache:  cache,
		shards: LikeCounterShardCount,
	}
}

func (c *ShardedLikeCounter) shardKey(videoID uint, shardIdx int) string {
	return c.cache.Key("like:delta:%d:shard:%d", videoID, shardIdx)
}

func (c *ShardedLikeCounter) allShardKeys(videoID uint) []string {
	keys := make([]string, c.shards)
	for i := 0; i < c.shards; i++ {
		keys[i] = c.shardKey(videoID, i)
	}
	return keys
}

// Incr routes a like/unlike delta to one of 16 shard keys deterministically by accountID % 16.
func (c *ShardedLikeCounter) Incr(ctx context.Context, videoID, accountID uint, delta int64) error {
	if c == nil || c.cache == nil || videoID == 0 || delta == 0 {
		return nil
	}
	shardIdx := int(accountID % uint(c.shards))
	key := c.shardKey(videoID, shardIdx)

	pipe := c.cache.Pipeline()
	if pipe == nil {
		return nil
	}
	pipe.IncrBy(ctx, key, delta)
	pipe.Expire(ctx, key, rediscache.JitterTTL(likeShardTTL, 0.1))
	_, err := pipe.Exec(ctx)
	return err
}

// GetDelta sums all 16 shard keys in a single MGET round-trip.
func (c *ShardedLikeCounter) GetDelta(ctx context.Context, videoID uint) (int64, error) {
	if c == nil || c.cache == nil || videoID == 0 {
		return 0, nil
	}
	vals, err := c.cache.MGet(ctx, c.allShardKeys(videoID)...)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, raw := range vals {
		if raw == nil {
			continue
		}
		if s, ok := raw.(string); ok {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				total += n
			}
		}
	}
	return total, nil
}

// DrainDelta atomically reads and resets all 16 shards via pipelined GETDEL so a background
// flusher can coalesce hundreds/thousands of hot-video likes into a single MySQL UPDATE.
func (c *ShardedLikeCounter) DrainDelta(ctx context.Context, videoID uint) (int64, error) {
	if c == nil || c.cache == nil || videoID == 0 {
		return 0, nil
	}
	pipe := c.cache.Pipeline()
	if pipe == nil {
		return 0, nil
	}
	keys := c.allShardKeys(videoID)
	cmds := make([]*goredis.StringCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.GetDel(ctx, k)
	}
	if _, err := pipe.Exec(ctx); err != nil && err != goredis.Nil {
		// Individual missing shards return redis.Nil; inspect per-command results below.
	}

	var total int64
	for _, cmd := range cmds {
		val, err := cmd.Result()
		if err != nil {
			continue
		}
		if n, err := strconv.ParseInt(val, 10, 64); err == nil {
			total += n
		}
	}
	return total, nil
}
