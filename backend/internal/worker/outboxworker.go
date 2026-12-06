package worker

import (
	"context"
	"encoding/json"
	"feedsystem_video_go/internal/feed"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"
	"fmt"
	"log"
	"time"

	oredis "github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func StartOutboxPoller(db *gorm.DB, tmq *rabbitmq.TimelineMQ) {
	if db == nil || tmq == nil {
		log.Printf("Outbox poller disabled: timeline mq is not initialized")
		return
	}

	go func() {
		for {
			processed := 0
			err := db.Transaction(func(tx *gorm.DB) error {
				var messages []video.OutboxMsg
				// FOR UPDATE SKIP LOCKED allows multiple API/Worker instances to poll
				// concurrently without picking up the same pending outbox rows.
				if err := tx.
					Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
					Where("status = ?", "pending").
					Order("create_time ASC").
					Limit(50).
					Find(&messages).Error; err != nil {
					return err
				}
				if len(messages) == 0 {
					return nil
				}

				for _, msg := range messages {
					pubCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					err := tmq.PublishVideo(pubCtx, msg.VideoID, msg.AuthorID, msg.CreateTime)
					cancel()

					if err == nil {
						if err := tx.Model(&video.OutboxMsg{}).
							Where("id = ?", msg.ID).
							Update("status", "sent").Error; err != nil {
							log.Printf("更新 outbox 状态失败: id=%d, err=%v", msg.ID, err)
							continue
						}
						processed++
					} else {
						log.Printf("投递MQ或等待Confirm失败: VideoID=%d, err=%v", msg.VideoID, err)
					}
				}
				return nil
			})
			if err != nil {
				log.Printf("Outbox poller 事务失败: %v", err)
			}
			if processed == 0 {
				time.Sleep(1 * time.Second)
			}
		}
	}()
}

func StartConsumer(tmq *rabbitmq.TimelineMQ, queueName string, redisClient *rediscache.Client, rmq *rabbitmq.RabbitMQ, fanout *feed.FanoutService) {
	if tmq == nil || rmq == nil || rmq.Conn == nil {
		log.Printf("Timeline consumer disabled: rabbitmq is not initialized")
		return
	}
	if redisClient == nil {
		log.Printf("Timeline consumer disabled: redis is not initialized")
		return
	}

	go func() {
		for {
			// 每次重连创建独立的 Channel，不与发布者共用
			ch, err := rmq.NewChannel()
			if err != nil {
				log.Printf("Timeline consumer: 创建 Channel 失败: %v, 5秒后重试", err)
				time.Sleep(5 * time.Second)
				continue
			}

			if err := ch.Qos(10, 0, false); err != nil {
				log.Printf("Timeline consumer: QoS 设置失败: %v", err)
			}

			msgs, err := ch.Consume(queueName, "", false, false, false, false, nil)
			if err != nil {
				log.Printf("Timeline consumer: 注册消费失败: %v, 5秒后重试", err)
				ch.Close()
				time.Sleep(5 * time.Second)
				continue
			}

			log.Printf("Timeline consumer 已启动, queue=%s", queueName)

			for msg := range msgs {
				var event rabbitmq.TimelineEvent
				if err := json.Unmarshal(msg.Body, &event); err != nil {
					log.Printf("Timeline consumer: 反序列化失败: %v", err)
					msg.Ack(false)
					continue
				}

				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				timelineKey := redisClient.Key("feed:global_timeline")
				err = redisClient.ZAdd(ctx, timelineKey, oredis.Z{
					Score:  float64(event.CreateTime),
					Member: fmt.Sprintf("%d", event.VideoID),
				})

				if err != nil {
					log.Printf("Timeline consumer: 写入Zset失败: %v", err)
					msg.Nack(false, true)
					cancel()
					continue
				}

				if err := redisClient.ZRemRangeByRank(ctx, timelineKey, 0, -1001); err != nil {
					log.Printf("Timeline consumer: ZRem失败: %v", err)
				}

				// Execute Push-Pull Hybrid fanout (author Outbox + normal author Inbox push).
				if fanout != nil && event.AuthorID > 0 {
					if _, _, err := fanout.FanoutOnPublish(ctx, event.AuthorID, event.VideoID, event.CreateTime); err != nil {
						log.Printf("Timeline consumer: 推拉扩散失败(author=%d, video=%d): %v", event.AuthorID, event.VideoID, err)
					}
				}

				msg.Ack(false)
				cancel()
			}

			// msgs channel 关闭说明 AMQP Channel 断开，关闭并重连
			ch.Close()
			log.Printf("Timeline consumer: Channel 断开, 5秒后重连...")
			time.Sleep(5 * time.Second)
		}
	}()
}
