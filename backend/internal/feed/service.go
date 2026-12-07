package feed

import (
	"context"
	"encoding/json"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"
	"fmt"
	"log"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/patrickmn/go-cache"
	redis "github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

type FeedService struct {
	repo          *FeedRepository
	likeRepo      *video.LikeRepository
	socialRepo    FollowingProvider
	rediscache    *rediscache.Client
	localcache    *cache.Cache
	cacheTTL      time.Duration
	bigVThreshold int64
	requestGroup  singleflight.Group
}

type CachedFeedData struct {
	PublicVideos []video.Video `json:"public_videos"`
}

func NewFeedService(repo *FeedRepository, likeRepo *video.LikeRepository, rediscache *rediscache.Client) *FeedService {
	return &FeedService{
		repo:          repo,
		likeRepo:      likeRepo,
		rediscache:    rediscache,
		localcache:    cache.New(3*time.Second, 5*time.Second),
		cacheTTL:      24 * time.Hour,
		bigVThreshold: DefaultBigVPromoteThreshold,
	}
}

func (f *FeedService) WithFollowingProvider(provider FollowingProvider) *FeedService {
	f.socialRepo = provider
	return f
}

func (f *FeedService) GetVideoByIDs(ctx context.Context, videoIDs []uint) ([]*video.Video, error) {
	// GetVideoByIDs 批量获取视频信息
	// 采用 L1(本地缓存) -> L2(Redis) -> L3(MySQL) 三级架构
	if len(videoIDs) == 0 {
		return []*video.Video{}, nil
	}

	videoMap := make(map[uint]*video.Video)
	//L1:本地缓存
	var missedL1 []uint
	for _, id := range videoIDs {
		cacheKey := f.rediscache.Key("video:entity:%d", id)
		if f.localcache != nil {
			if v, found := f.localcache.Get(cacheKey); found {
				if data, ok := v.(video.Video); ok {
					videoMap[id] = &data
					continue
				}
			}
		}
		// 记录未命中的 ID，准备进入下一级缓存
		missedL1 = append(missedL1, id)
	}

	if len(missedL1) == 0 {
		return buildOrderedResult(videoIDs, videoMap), nil
	}

	//L2:redis
	var missedL2 []uint
	if len(missedL1) > 0 {
		cacheKeys := make([]string, len(missedL1))
		for i, id := range missedL1 {
			cacheKeys[i] = f.rediscache.Key("video:entity:%d", id)
		}

		cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		results, err := f.rediscache.MGet(cacheCtx, cacheKeys...)
		cancel()

		if err == nil {
			for i, res := range results {
				id := missedL1[i]
				if res != nil {
					if str, ok := res.(string); ok {
						var v video.Video
						if err := json.Unmarshal([]byte(str), &v); err == nil {
							videoMap[id] = &v
							// 回写更新 L1 本地缓存
							if f.localcache != nil {
								f.localcache.Set(cacheKeys[i], v, 5*time.Second)
							}
							continue
						}
					}
				}
				missedL2 = append(missedL2, id)
			}
		} else {
			// 如果 Redis 挂了或者超时了，全部降级到 L3
			missedL2 = missedL1
			log.Printf("L2 Redis MGet 失败，全部降级到 MySQL: %v", err)
		}
	}

	if len(missedL2) == 0 {
		return buildOrderedResult(videoIDs, videoMap), nil
	}

	//L3:MySQL
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, id := range missedL2 {
		wg.Add(1)
		go func(videoID uint) {
			defer wg.Done()
			sfKey := f.rediscache.Key("sf:entity:%d", videoID)

			v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
				videoList, err := f.repo.GetByIDs(ctx, []uint{videoID})

				if err != nil || len(videoList) == 0 {
					return nil, err
				}

				safeCopy := *videoList[0]
				cachekey := f.rediscache.Key("video:entity:%d", safeCopy.ID)
				if b, err := json.Marshal(safeCopy); err == nil {
					//异步回写redis
					go func(k string, b []byte) {
						setCtx, setCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
						defer setCancel()

						f.rediscache.SetBytes(setCtx, k, b, rediscache.JitterTTL(time.Hour, 0.1))
					}(cachekey, b)
				}
				return videoList[0], err
			})

			if err == nil && v != nil {
				safeCopy := *(v.(*video.Video))
				mu.Lock()
				videoMap[id] = &safeCopy
				mu.Unlock()
				f.localcache.Set(f.rediscache.Key("video:entity:%d", safeCopy.ID), safeCopy, 5*time.Second)
			}
		}(id)
	}
	wg.Wait()
	return buildOrderedResult(videoIDs, videoMap), nil
}

// 查询最新视频 (冷热分离 + (create_time, id) 复合游标 + limit+1 精准分页)
func (f *FeedService) ListLatest(ctx context.Context, limit int, latestBefore time.Time, latestID uint, viewerAccountID uint) (ListLatestResponse, error) {
	if f.rediscache == nil {
		return f.listLatestFromDB(ctx, limit, latestBefore, latestID, viewerAccountID)
	}

	// 获取 ZSET 中最老的一条数据
	zsetTail, err := f.rediscache.ZRangeWithScores(ctx, f.rediscache.Key("feed:global_timeline"), 0, 0)

	if err != nil {
		return f.listLatestFromDB(ctx, limit, latestBefore, latestID, viewerAccountID)
	}

	isZsetEmpty := len(zsetTail) == 0

	if isZsetEmpty {
		//全局静态锁：无视所有用户的不同时间戳游标
		sfKey := f.rediscache.Key("sf:fallback:global_timeline_rebuild")

		v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
			// 无视游标，直接去 MySQL 捞最新的 1000 条
			dbVideos, err := f.repo.ListLatest(ctx, 1000, time.Time{}, 0)
			if err != nil {
				return nil, err
			}
			if len(dbVideos) == 0 {
				return "EMPTY_DB", nil // 防无限递归
			}

			// 重建 ZSET
			bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var zElements []redis.Z
			for _, vid := range dbVideos {
				zElements = append(zElements, redis.Z{
					Score:  float64(vid.CreateTime.UnixMilli()),
					Member: fmt.Sprintf("%d", vid.ID),
				})
			}
			f.rediscache.ZAdd(bgCtx, f.rediscache.Key("feed:global_timeline"), zElements...)
			return "SUCCESS", nil
		})

		if err != nil {
			return ListLatestResponse{}, err
		}
		if v == "EMPTY_DB" {
			return ListLatestResponse{HasMore: false}, nil
		}

		// 让所有被阻塞的请求重新查一遍
		return f.ListLatest(ctx, limit, latestBefore, latestID, viewerAccountID)
	}

	watermark := int64(zsetTail[0].Score)
	reqTime := time.Now().UnixMilli()
	if !latestBefore.IsZero() {
		reqTime = latestBefore.UnixMilli()
	}

	// Fetch limit+1 items across hot/cold paths so HasMore is exact without an extra empty page.
	targetCount := limit + 1
	var baseVideos []*video.Video

	if reqTime <= watermark {
		// 冷数据降级查库
		sfKey := f.rediscache.Key("sf:cold:listLatest:%d:%d:%d", targetCount, reqTime, latestID)
		v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
			return f.repo.ListLatest(ctx, targetCount, latestBefore, latestID)
		})
		if err != nil {
			return ListLatestResponse{}, err
		}
		baseVideos = v.([]*video.Video)
		// 不回写 ZSET，防止冷数据污染热点时间线

	} else {
		// 热数据直接查 Redis
		maxScore := "+inf"
		fetchCount := int64(targetCount)
		if !latestBefore.IsZero() {
			if latestID > 0 {
				// Composite cursor: include same-millisecond items and tie-break by ID.
				maxScore = fmt.Sprintf("%d", reqTime)
				fetchCount = int64(targetCount + 10)
			} else {
				maxScore = fmt.Sprintf("%d", reqTime-1)
			}
		}

		videoIDsStr, err := f.rediscache.ZRevRangeByScore(ctx, f.rediscache.Key("feed:global_timeline"), maxScore, "-inf", 0, fetchCount)
		if err != nil {
			return ListLatestResponse{}, err
		}

		var videoIDs []uint
		for _, idStr := range videoIDsStr {
			if id, err := strconv.ParseUint(idStr, 10, 64); err == nil {
				videoIDs = append(videoIDs, uint(id))
			}
		}

		if len(videoIDs) > 0 {
			fetched, err := f.GetVideoByIDs(ctx, videoIDs)
			if err != nil {
				return ListLatestResponse{}, err
			}
			if !latestBefore.IsZero() && latestID > 0 {
				// Deterministic ordering & strict composite cursor filtering for same-ms publishes.
				sort.Slice(fetched, func(i, j int) bool {
					ti, tj := fetched[i].CreateTime.UnixMilli(), fetched[j].CreateTime.UnixMilli()
					if ti != tj {
						return ti > tj
					}
					return fetched[i].ID > fetched[j].ID
				})
				filtered := make([]*video.Video, 0, len(fetched))
				for _, v := range fetched {
					vt := v.CreateTime.UnixMilli()
					if vt < reqTime || (vt == reqTime && v.ID < latestID) {
						filtered = append(filtered, v)
					}
				}
				baseVideos = filtered
			} else {
				baseVideos = fetched
			}
			if len(baseVideos) > targetCount {
				baseVideos = baseVideos[:targetCount]
			}
		}

		// 刚好击穿了冷热边界，用复合游标从冷库无缝拼接剩余条数（包含探路的 +1 条）
		if len(baseVideos) < targetCount {
			remainLimit := targetCount - len(baseVideos)

			var coldCursor time.Time
			var coldCursorID uint
			if len(baseVideos) > 0 {
				last := baseVideos[len(baseVideos)-1]
				coldCursor = last.CreateTime
				coldCursorID = last.ID
			} else {
				coldCursor = latestBefore
				coldCursorID = latestID
			}

			sfKey := f.rediscache.Key("sf:stitch:listLatest:%d:%d:%d", remainLimit, coldCursor.UnixMilli(), coldCursorID)
			v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
				return f.repo.ListLatest(ctx, remainLimit, coldCursor, coldCursorID)
			})

			if err == nil {
				coldVideos := v.([]*video.Video)
				baseVideos = append(baseVideos, coldVideos...)
			}
		}
	}

	hasMore := len(baseVideos) > limit
	if hasMore {
		baseVideos = baseVideos[:limit]
	}

	var nextTime int64
	var nextID uint
	if len(baseVideos) > 0 {
		last := baseVideos[len(baseVideos)-1]
		nextTime = last.CreateTime.UnixMilli()
		nextID = last.ID
	}

	feedVideos, err := f.buildFeedVideos(ctx, baseVideos, viewerAccountID)
	if err != nil {
		return ListLatestResponse{}, err
	}

	return ListLatestResponse{
		VideoList: feedVideos,
		NextTime:  nextTime,
		NextID:    nextID,
		HasMore:   hasMore,
	}, nil
}

func (f *FeedService) listLatestFromDB(ctx context.Context, limit int, latestBefore time.Time, latestID uint, viewerAccountID uint) (ListLatestResponse, error) {
	videos, err := f.repo.ListLatest(ctx, limit+1, latestBefore, latestID)
	if err != nil {
		return ListLatestResponse{}, err
	}
	hasMore := len(videos) > limit
	if hasMore {
		videos = videos[:limit]
	}
	feedVideos, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListLatestResponse{}, err
	}
	var nextTime int64
	var nextID uint
	if len(videos) > 0 {
		last := videos[len(videos)-1]
		nextTime = last.CreateTime.UnixMilli()
		nextID = last.ID
	}
	return ListLatestResponse{
		VideoList: feedVideos,
		NextTime:  nextTime,
		NextID:    nextID,
		HasMore:   hasMore,
	}, nil
}

// 按照点赞数查询视频
func (f *FeedService) ListLikesCount(ctx context.Context, limit int, cursor *LikesCountCursor, viewerAccountID uint) (ListLikesCountResponse, error) {
	videos, err := f.repo.ListLikesCountWithCursor(ctx, limit, cursor)
	if err != nil {
		return ListLikesCountResponse{}, err
	}
	hasMore := len(videos) == limit
	feedVideos, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListLikesCountResponse{}, err
	}
	resp := ListLikesCountResponse{
		VideoList: feedVideos,
		HasMore:   hasMore,
	}
	if len(videos) > 0 {
		last := videos[len(videos)-1]
		nextLikesCountBefore := last.LikesCount
		nextIDBefore := last.ID
		resp.NextLikesCountBefore = &nextLikesCountBefore
		resp.NextIDBefore = &nextIDBefore
	}
	return resp, nil
}

// 按照关注列表查询视频（优先推拉结合 Inbox + 大V Outbox K路堆归并，冷尾或降级无缝回源 MySQL）
func (f *FeedService) ListByFollowing(ctx context.Context, limit int, latestBefore time.Time, viewerAccountID uint) (ListByFollowingResponse, error) {
	if viewerAccountID > 0 && f.rediscache != nil && f.socialRepo != nil {
		if resp, ok := f.listByFollowingHybrid(ctx, limit, latestBefore, viewerAccountID); ok {
			return resp, nil
		}
	}

	doListByFollowingFromDB := func() (ListByFollowingResponse, error) {
		videos, err := f.repo.ListByFollowing(ctx, limit, viewerAccountID, latestBefore)
		if err != nil {
			return ListByFollowingResponse{}, err
		}
		var nextTime int64
		if len(videos) > 0 {
			nextTime = videos[len(videos)-1].CreateTime.Unix()
		} else {
			nextTime = 0
		}
		hasMore := len(videos) == limit
		feedVideos, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
		if err != nil {
			return ListByFollowingResponse{}, err
		}
		resp := ListByFollowingResponse{
			VideoList: feedVideos,
			NextTime:  nextTime,
			HasMore:   hasMore,
		}
		return resp, nil
	}
	var cacheKey string
	if viewerAccountID != 0 && f.rediscache != nil {
		before := int64(0)
		if !latestBefore.IsZero() {
			before = latestBefore.Unix()
		}
		cacheKey = f.rediscache.Key("feed:listByFollowing:limit=%d:accountID=%d:before=%d", limit, viewerAccountID, before)
		cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()

		b, err := f.rediscache.GetBytes(cacheCtx, cacheKey)
		if err == nil {
			var cached ListByFollowingResponse
			if err := json.Unmarshal(b, &cached); err == nil {
				return cached, nil
			}
		} else if rediscache.IsMiss(err) { // 缓存未命中
			lockKey := "lock:" + cacheKey
			// 缓存未命中，尝试加锁
			token, locked, _ := f.rediscache.Lock(cacheCtx, lockKey, 500*time.Millisecond)
			if locked {
				defer func() { _ = f.rediscache.Unlock(context.Background(), lockKey, token) }()
				if b, err := f.rediscache.GetBytes(cacheCtx, cacheKey); err == nil {
					var cached ListByFollowingResponse
					if err := json.Unmarshal(b, &cached); err == nil {
						return cached, nil
					}
				} else { // 缓存未命中，从数据库中查询
					resp, err := doListByFollowingFromDB()
					if err != nil {
						return ListByFollowingResponse{}, err
					}
					if b, err := json.Marshal(resp); err == nil {
						_ = f.rediscache.SetBytes(cacheCtx, cacheKey, b, rediscache.JitterTTL(f.cacheTTL, 0.1))
					}
					return resp, nil
				}
			} else {
				for i := 0; i < 5; i++ {
					time.Sleep(20 * time.Millisecond)
					if b, err := f.rediscache.GetBytes(cacheCtx, cacheKey); err == nil {
						var cached ListByFollowingResponse
						if err := json.Unmarshal(b, &cached); err == nil {
							return cached, nil
						}
					}
				}
			}
		}
	}

	resp, err := doListByFollowingFromDB()
	if err != nil {
		return ListByFollowingResponse{}, err
	}
	if cacheKey != "" {
		if b, err := json.Marshal(resp); err == nil {
			cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			_ = f.rediscache.SetBytes(cacheCtx, cacheKey, b, rediscache.JitterTTL(f.cacheTTL, 0.1))
		}
	}
	return resp, nil
}

type followingMetaCache struct {
	HasFollowing bool   `json:"has_following"`
	BigVIDs      []uint `json:"big_v_ids"`
}

func (f *FeedService) getFollowingMeta(ctx context.Context, viewerAccountID uint) (followingMetaCache, error) {
	cacheKey := f.rediscache.Key("feed:following:meta:%d", viewerAccountID)

	// L1: in-process cache (5s)
	if f.localcache != nil {
		if v, ok := f.localcache.Get(cacheKey); ok {
			if meta, ok := v.(followingMetaCache); ok {
				return meta, nil
			}
		}
	}

	// L2: Redis cache (60s ± 10% jitter)
	if f.rediscache != nil {
		opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		b, err := f.rediscache.GetBytes(opCtx, cacheKey)
		cancel()
		if err == nil && len(b) > 0 {
			var meta followingMetaCache
			if json.Unmarshal(b, &meta) == nil {
				if f.localcache != nil {
					f.localcache.Set(cacheKey, meta, 5*time.Second)
				}
				return meta, nil
			}
		}
	}

	// L3: MySQL behind singleflight to coalesce concurrent cache-miss refreshes
	val, err, _ := f.requestGroup.Do(cacheKey, func() (any, error) {
		if f.rediscache != nil {
			opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			b, err := f.rediscache.GetBytes(opCtx, cacheKey)
			cancel()
			if err == nil && len(b) > 0 {
				var meta followingMetaCache
				if json.Unmarshal(b, &meta) == nil {
					if f.localcache != nil {
						f.localcache.Set(cacheKey, meta, 5*time.Second)
					}
					return meta, nil
				}
			}
		}

		followingIDs, err := f.socialRepo.GetFollowingIDs(ctx, viewerAccountID, 500)
		if err != nil {
			return followingMetaCache{}, err
		}
		meta := followingMetaCache{
			HasFollowing: len(followingIDs) > 0,
			BigVIDs:      []uint{},
		}
		if len(followingIDs) > 0 {
			followerCounts, err := f.socialRepo.BatchCountFollowers(ctx, followingIDs)
			if err != nil {
				return followingMetaCache{}, err
			}
			threshold := f.bigVThreshold
			if threshold <= 0 {
				threshold = DefaultBigVPromoteThreshold
			}
			for _, authorID := range followingIDs {
				if followerCounts[authorID] >= threshold {
					meta.BigVIDs = append(meta.BigVIDs, authorID)
				}
			}
		}

		if f.localcache != nil {
			f.localcache.Set(cacheKey, meta, 5*time.Second)
		}
		if f.rediscache != nil {
			if b, err := json.Marshal(meta); err == nil {
				opCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				_ = f.rediscache.SetBytes(opCtx, cacheKey, b, rediscache.JitterTTL(60*time.Second, 0.1))
				cancel()
			}
		}
		return meta, nil
	})
	if err != nil {
		return followingMetaCache{}, err
	}
	return val.(followingMetaCache), nil
}

// listByFollowingHybrid executes the Push-Pull Hybrid read path:
// 1) Resolve followed Big-Vs via L1/L2/singleflight-cached social metadata (0 MySQL on cache hit).
// 2) Pull user's Inbox (all normal authors) + K Big-V Outboxes in 1 Redis Pipeline RTT.
// 3) K-way max-heap merge with video_id deduplication and limit+1 lookahead.
// 4) Hydrate video entities via L1/L2/L3 GetVideoByIDs.
func (f *FeedService) listByFollowingHybrid(ctx context.Context, limit int, latestBefore time.Time, viewerAccountID uint) (ListByFollowingResponse, bool) {
	meta, err := f.getFollowingMeta(ctx, viewerAccountID)
	if err != nil {
		return ListByFollowingResponse{}, false
	}
	if !meta.HasFollowing {
		return ListByFollowingResponse{VideoList: []FeedVideoItem{}, NextTime: 0, HasMore: false}, true
	}
	bigVIDs := meta.BigVIDs

	var maxScoreMs int64
	if !latestBefore.IsZero() {
		maxScoreMs = latestBefore.UnixMilli()
	}

	opCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
	defer cancel()

	entries, hasMore, _, err := FetchHybridFollowingEntries(opCtx, f.rediscache, viewerAccountID, bigVIDs, maxScoreMs, limit)
	if err != nil || len(entries) == 0 {
		// Cold user or cold tail beyond Redis inbox/outbox window -> fall back to MySQL.
		return ListByFollowingResponse{}, false
	}

	videoIDs := make([]uint, 0, len(entries))
	for _, e := range entries {
		videoIDs = append(videoIDs, e.VideoID)
	}

	baseVideos, err := f.GetVideoByIDs(ctx, videoIDs)
	if err != nil || len(baseVideos) == 0 {
		return ListByFollowingResponse{}, false
	}

	items, err := f.buildFeedVideos(ctx, baseVideos, viewerAccountID)
	if err != nil {
		return ListByFollowingResponse{}, false
	}

	var nextTime int64
	if len(baseVideos) > 0 {
		nextTime = baseVideos[len(baseVideos)-1].CreateTime.Unix()
	}
	return ListByFollowingResponse{
		VideoList: items,
		NextTime:  nextTime,
		HasMore:   hasMore,
	}, true
}

func (f *FeedService) ListByPopularity(ctx context.Context, limit int, reqAsOf int64, offset int, viewerAccountID uint, latestPopularity int64, latestBefore time.Time, latestIDBefore uint) (ListByPopularityResponse, error) {
	// Redis 热榜（稳定分页：as_of + offset）
	if f.rediscache != nil {
		asOf := time.Now().UTC().Truncate(time.Minute)
		if reqAsOf > 0 {
			asOf = time.Unix(reqAsOf, 0).UTC().Truncate(time.Minute)
		}

		dest := f.rediscache.Key("hot:video:merge:1m:%s", asOf.Format("200601021504")) // 快照key：同一个as_of页内复用
		opCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
		defer cancel()

		exists, _ := f.rediscache.Exists(opCtx, dest)
		if !exists {
			sfKey := "sf:hot:merge:" + asOf.Format("200601021504")
			_, _, _ = f.requestGroup.Do(sfKey, func() (interface{}, error) {
				if ok, _ := f.rediscache.Exists(opCtx, dest); ok {
					return nil, nil
				}
				return video.BuildPopularitySnapshot(opCtx, f.rediscache, asOf)
			})
		}

		// Fetch limit+1 members to accurately determine HasMore without an extra empty page.
		start := int64(offset)
		stop := start + int64(limit)
		members, err := f.rediscache.ZRevRange(opCtx, dest, start, stop)
		if err == nil && len(members) == 0 {
			if offset > 0 {
				return ListByPopularityResponse{
					VideoList:  []FeedVideoItem{},
					AsOf:       asOf.Unix(),
					NextOffset: offset,
					HasMore:    false,
				}, nil
			}
		}
		if err == nil && len(members) > 0 {
			hasMore := len(members) > limit
			if hasMore {
				members = members[:limit]
			}
			ids := make([]uint, 0, len(members))
			for _, m := range members {
				u, err := strconv.ParseUint(m, 10, 64)
				if err == nil && u > 0 {
					ids = append(ids, uint(u))
				}
			}

			videos, err := f.repo.GetByIDs(ctx, ids)
			if err == nil {
				byID := make(map[uint]*video.Video, len(videos))
				for _, v := range videos {
					byID[v.ID] = v
				}
				ordered := make([]*video.Video, 0, len(ids))
				for _, id := range ids {
					if v := byID[id]; v != nil {
						ordered = append(ordered, v)
					}
				}
				items, err := f.buildFeedVideos(ctx, ordered, viewerAccountID)
				if err != nil {
					return ListByPopularityResponse{}, err
				}
				resp := ListByPopularityResponse{
					VideoList:  items,
					AsOf:       asOf.Unix(),
					NextOffset: offset + len(items),
					HasMore:    hasMore,
				}
				if len(ordered) > 0 {
					last := ordered[len(ordered)-1]
					nextPopularity := last.Popularity
					nextBefore := last.CreateTime
					nextID := last.ID
					resp.NextLatestPopularity = &nextPopularity
					resp.NextLatestBefore = &nextBefore
					resp.NextLatestIDBefore = &nextID
				}
				return resp, nil
			}
		}
	}

	videos, err := f.repo.ListByPopularity(ctx, limit, latestPopularity, latestBefore, latestIDBefore)
	if err != nil {
		return ListByPopularityResponse{}, err
	}
	items, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListByPopularityResponse{}, err
	}
	resp := ListByPopularityResponse{
		VideoList:  items,
		AsOf:       0,
		NextOffset: 0,
		HasMore:    len(items) == limit,
	}
	if len(videos) > 0 {
		last := videos[len(videos)-1]
		nextPopularity := last.Popularity
		nextBefore := last.CreateTime
		nextID := last.ID
		resp.NextLatestPopularity = &nextPopularity
		resp.NextLatestBefore = &nextBefore
		resp.NextLatestIDBefore = &nextID
	}
	return resp, nil
}

func (f *FeedService) buildFeedVideos(ctx context.Context, videos []*video.Video, viewerAccountID uint) ([]FeedVideoItem, error) {
	feedVideos := make([]FeedVideoItem, 0, len(videos))
	videoIDs := make([]uint, len(videos))
	for i, v := range videos {
		videoIDs[i] = v.ID
	}
	likedMap, err := f.likeRepo.BatchGetLiked(ctx, videoIDs, viewerAccountID)
	if err != nil {
		return nil, err
	}
	for _, video := range videos {
		feedVideos = append(feedVideos, FeedVideoItem{
			ID:          video.ID,
			Author:      FeedAuthor{ID: video.AuthorID, Username: video.Username},
			Title:       video.Title,
			Description: video.Description,
			PlayURL:     video.PlayURL,
			CoverURL:    video.CoverURL,
			CreateTime:  video.CreateTime.Unix(),
			LikesCount:  video.LikesCount,
			IsLiked:     likedMap[video.ID],
		})
	}
	return feedVideos, nil
}

func buildOrderedResult(orderedIDs []uint, dataMap map[uint]*video.Video) []*video.Video {
	res := make([]*video.Video, 0, len(orderedIDs))
	for _, id := range orderedIDs {
		if v, exits := dataMap[id]; exits && v != nil {
			res = append(res, v)
		}
	}
	return res
}

func (f *FeedService) ListByTag(ctx context.Context, tagName string, limit int, viewerAccountID uint) ([]FeedVideoItem, error) {
	videos, err := f.repo.ListByTag(ctx, tagName, limit)
	if err != nil {
		return nil, err
	}
	return f.buildFeedVideos(ctx, videos, viewerAccountID)
}
