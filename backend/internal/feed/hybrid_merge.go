package feed

import (
	"container/heap"
	"context"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"fmt"
	"strconv"

	redis "github.com/redis/go-redis/v9"
)

// FeedEntry represents a lightweight timeline pointer stored in Redis Inbox/Outbox ZSets.
type FeedEntry struct {
	VideoID      uint
	CreateTimeMs int64
}

type mergeNode struct {
	entry     FeedEntry
	streamIdx int
	elemIdx   int
}

// feedMaxHeap orders entries by (CreateTimeMs DESC, VideoID DESC) for deterministic K-way merge.
type feedMaxHeap []mergeNode

func (h feedMaxHeap) Len() int { return len(h) }
func (h feedMaxHeap) Less(i, j int) bool {
	if h[i].entry.CreateTimeMs != h[j].entry.CreateTimeMs {
		return h[i].entry.CreateTimeMs > h[j].entry.CreateTimeMs
	}
	return h[i].entry.VideoID > h[j].entry.VideoID
}
func (h feedMaxHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *feedMaxHeap) Push(x interface{}) { *h = append(*h, x.(mergeNode)) }
func (h *feedMaxHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// MergeFeedsKWay performs an O(N log K) K-way merge across pre-sorted descending streams
// (e.g. 1 user Inbox + K Big-V Outboxes), deduplicating overlapping VideoIDs (which occur
// during Big-V promotion/demotion transitions) and using limit+1 lookahead for exact HasMore.
func MergeFeedsKWay(streams [][]FeedEntry, limit int) ([]FeedEntry, bool) {
	if limit <= 0 || len(streams) == 0 {
		return nil, false
	}

	h := make(feedMaxHeap, 0, len(streams))
	for i, s := range streams {
		if len(s) > 0 {
			h = append(h, mergeNode{entry: s[0], streamIdx: i, elemIdx: 0})
		}
	}
	heap.Init(&h)

	target := limit + 1
	result := make([]FeedEntry, 0, target)
	seen := make(map[uint]struct{}, target)

	for h.Len() > 0 && len(result) < target {
		top := heap.Pop(&h).(mergeNode)
		if _, dup := seen[top.entry.VideoID]; !dup {
			seen[top.entry.VideoID] = struct{}{}
			result = append(result, top.entry)
		}
		nextIdx := top.elemIdx + 1
		if nextIdx < len(streams[top.streamIdx]) {
			heap.Push(&h, mergeNode{
				entry:     streams[top.streamIdx][nextIdx],
				streamIdx: top.streamIdx,
				elemIdx:   nextIdx,
			})
		}
	}

	hasMore := len(result) > limit
	if hasMore {
		result = result[:limit]
	}
	return result, hasMore
}

// FetchHybridFollowingEntries pulls 1 Inbox (all normal authors) + K Big-V Outboxes in a single
// Redis Pipeline round-trip and merges them via K-way heap merge with deduplication.
func FetchHybridFollowingEntries(
	ctx context.Context,
	cache *rediscache.Client,
	viewerID uint,
	bigVIDs []uint,
	maxScoreMs int64,
	limit int,
) ([]FeedEntry, bool, int, error) {
	if cache == nil || viewerID == 0 || limit <= 0 {
		return nil, false, 0, nil
	}

	maxScore := "+inf"
	if maxScoreMs > 0 {
		maxScore = fmt.Sprintf("%d", maxScoreMs-1)
	}
	perStreamCount := int64(limit + 1)

	pipe := cache.Pipeline()
	if pipe == nil {
		return nil, false, 0, nil
	}

	cmds := make([]*redis.ZSliceCmd, 0, 1+len(bigVIDs))
	cmds = append(cmds, pipe.ZRevRangeByScoreWithScores(ctx, InboxKey(cache, viewerID), &redis.ZRangeBy{
		Max:   maxScore,
		Min:   "-inf",
		Count: perStreamCount,
	}))
	for _, bigVID := range bigVIDs {
		cmds = append(cmds, pipe.ZRevRangeByScoreWithScores(ctx, OutboxKey(cache, bigVID), &redis.ZRangeBy{
			Max:   maxScore,
			Min:   "-inf",
			Count: perStreamCount,
		}))
	}

	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, false, len(cmds), err
	}

	streams := make([][]FeedEntry, 0, len(cmds))
	for _, cmd := range cmds {
		zs, err := cmd.Result()
		if err != nil || len(zs) == 0 {
			continue
		}
		stream := make([]FeedEntry, 0, len(zs))
		for _, z := range zs {
			idStr, ok := z.Member.(string)
			if !ok {
				continue
			}
			id, err := strconv.ParseUint(idStr, 10, 64)
			if err != nil || id == 0 {
				continue
			}
			stream = append(stream, FeedEntry{
				VideoID:      uint(id),
				CreateTimeMs: int64(z.Score),
			})
		}
		if len(stream) > 0 {
			streams = append(streams, stream)
		}
	}

	merged, hasMore := MergeFeedsKWay(streams, limit)
	return merged, hasMore, len(cmds), nil
}
