package feed

import (
	"context"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"fmt"
	"time"

	redis "github.com/redis/go-redis/v9"
)

const (
	// DefaultBigVPromoteThreshold is the follower count above which an author switches to pull-only.
	DefaultBigVPromoteThreshold int64 = 1000
	// DefaultBigVDemoteThreshold provides hysteresis to prevent boundary flapping around the threshold.
	DefaultBigVDemoteThreshold int64 = 800

	DefaultInboxMaxLen  int64         = 500
	DefaultOutboxMaxLen int64         = 500
	DefaultBoxTTL       time.Duration = 7 * 24 * time.Hour
	fanoutPipeBatchSize               = 200
)

type FanoutMode string

const (
	FanoutModePush FanoutMode = "push"
	FanoutModePull FanoutMode = "pull"
)

// FollowerProvider abstracts social graph queries so FanoutService can be tested without MySQL.
type FollowerProvider interface {
	CountFollowers(ctx context.Context, vloggerID uint) (int64, error)
	GetFollowerIDs(ctx context.Context, vloggerID uint, limit int) ([]uint, error)
}

// FollowingProvider abstracts following graph queries for the hybrid read path.
type FollowingProvider interface {
	GetFollowingIDs(ctx context.Context, followerID uint, limit int) ([]uint, error)
	BatchCountFollowers(ctx context.Context, vloggerIDs []uint) (map[uint]int64, error)
}

// IsBigV evaluates whether an author is treated as a Big-V using dual-threshold hysteresis.
func IsBigV(followerCount int64, prevBigV bool, promoteThreshold, demoteThreshold int64) bool {
	if promoteThreshold <= 0 {
		promoteThreshold = DefaultBigVPromoteThreshold
	}
	if demoteThreshold <= 0 || demoteThreshold > promoteThreshold {
		demoteThreshold = promoteThreshold * 8 / 10
	}
	if prevBigV {
		return followerCount >= demoteThreshold
	}
	return followerCount >= promoteThreshold
}

func InboxKey(cache *rediscache.Client, userID uint) string {
	return cache.Key("feed:inbox:%d", userID)
}

func OutboxKey(cache *rediscache.Client, authorID uint) string {
	return cache.Key("feed:outbox:%d", authorID)
}

type FanoutService struct {
	cache            *rediscache.Client
	followers        FollowerProvider
	promoteThreshold int64
	inboxMaxLen      int64
	outboxMaxLen     int64
	boxTTL           time.Duration
}

func NewFanoutService(cache *rediscache.Client, followers FollowerProvider) *FanoutService {
	return &FanoutService{
		cache:            cache,
		followers:        followers,
		promoteThreshold: DefaultBigVPromoteThreshold,
		inboxMaxLen:      DefaultInboxMaxLen,
		outboxMaxLen:     DefaultOutboxMaxLen,
		boxTTL:           DefaultBoxTTL,
	}
}

func (s *FanoutService) WithThreshold(promoteThreshold int64) *FanoutService {
	if promoteThreshold > 0 {
		s.promoteThreshold = promoteThreshold
	}
	return s
}

// FanoutOnPublish executes the Push-Pull Hybrid write path when a video is published:
//  1. Always writes to the author's Redis Outbox ZSet (O(log N) read source for Big-V pull).
//  2. If author follower count >= threshold (Big-V), skips push fanout to avoid write amplification.
//  3. Otherwise, batches pipelined writes into each follower's Redis Inbox ZSet (capped & TTL-jittered).
func (s *FanoutService) FanoutOnPublish(ctx context.Context, authorID, videoID uint, createTimeMs int64) (FanoutMode, int, error) {
	if s == nil || s.cache == nil || authorID == 0 || videoID == 0 {
		return FanoutModePull, 0, nil
	}

	entry := redis.Z{
		Score:  float64(createTimeMs),
		Member: fmt.Sprintf("%d", videoID),
	}

	// Step 1: Always record in author's Outbox.
	outboxTTL := rediscache.JitterTTL(s.boxTTL, 0.1)
	if err := s.cache.ZAddTrimAndExpire(ctx, OutboxKey(s.cache, authorID), entry, s.outboxMaxLen, outboxTTL); err != nil {
		return FanoutModePull, 0, err
	}

	if s.followers == nil {
		return FanoutModePull, 0, nil
	}

	// Step 2: Threshold split (Big-V -> pull only; normal author -> push to followers' inbox).
	followerCount, err := s.followers.CountFollowers(ctx, authorID)
	if err != nil {
		return FanoutModePull, 0, err
	}
	if followerCount >= s.promoteThreshold {
		return FanoutModePull, 0, nil
	}
	if followerCount == 0 {
		return FanoutModePush, 0, nil
	}

	followerIDs, err := s.followers.GetFollowerIDs(ctx, authorID, int(s.promoteThreshold))
	if err != nil {
		return FanoutModePush, 0, err
	}

	// Step 3: Pipelined write-fanout in chunks to minimize Redis RTTs.
	pushed := 0
	for start := 0; start < len(followerIDs); start += fanoutPipeBatchSize {
		end := start + fanoutPipeBatchSize
		if end > len(followerIDs) {
			end = len(followerIDs)
		}
		pipe := s.cache.Pipeline()
		if pipe == nil {
			break
		}
		for _, fid := range followerIDs[start:end] {
			if fid == 0 {
				continue
			}
			key := InboxKey(s.cache, fid)
			pipe.ZAdd(ctx, key, entry)
			pipe.ZRemRangeByRank(ctx, key, 0, -(s.inboxMaxLen + 1))
			pipe.Expire(ctx, key, rediscache.JitterTTL(s.boxTTL, 0.1))
			pushed++
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return FanoutModePush, pushed, err
		}
	}

	return FanoutModePush, pushed, nil
}
