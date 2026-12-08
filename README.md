# PulseFeed · 高并发内容流与实时热点引擎

面向**高并发读**与**突发互动写**的内容社区后端服务，基于 **Go / Gin / GORM / MySQL / Redis / RabbitMQ** 构建，采用 **API / Worker 双进程解耦**架构，重点解决信息流推拉权衡、实时热榜缓存击穿惊群、互动写削峰与数据一致性、可靠事件发布等典型高并发工程问题。

---

## 一、系统全景架构

```text
                    ┌──────────────────────────────────────────┐
                    │       API 进程 (Gin HTTP Server)         │
  HTTP 请求 ───────▶│  双 Token 有状态鉴权 · Redis Lua 原子限流  │
                    │  ├─ 刷最新 / 关注 / 热榜 (L1/L2/L3 缓存)  │
                    │  ├─ 点赞 / 评论 / 关注 (写 MQ + 降级直写)  │
                    │  └─ 发视频 (视频表 + Outbox 同事务落库)    │
                    └──────────┬──────────┬───────────┬────────┘
                               │          │           │
                    ┌──────────▼──┐ ┌─────▼───┐ ┌─────▼────────────────┐
                    │    Redis    │ │  MySQL  │ │       RabbitMQ       │
                    │ L2 实体缓存  │ │ videos  │ │ 5 个 Topic 领域队列  │
                    │ Inbox/Outbox│ │ likes   │ │  (like/comment/social│
                    │ 60 分钟热桶  │ │ socials │ │   popularity/timeline│
                    │ 16 分片计数  │ │ outbox  │ │ + DLX 死信交换机(#)  │
                    └──────────▲──┘ └─────▲───┘ └─────▲────────────────┘
                               │          │           │
                    ┌──────────┴──────────┴───────────┴────────┐
                    │         Worker 进程 (后台常驻)            │
                    │  ├─ OutboxPoller (SKIP LOCKED + Confirm) │
                    │  ├─ TimelineConsumer (推拉扩散 Fanout)    │
                    │  ├─ LikeWorker (单事务幂等 + 串行删缓存)  │
                    │  └─ PopularityWorker (20s 后台预聚合)     │
                    └──────────────────────────────────────────┘
```

---

## 二、核心技术亮点

### 1. 关注流推拉结合 + 全链路瓶颈调优
- **推拉结合（Fanout）**：普通作者（粉丝 `< 1000`）发布视频时经 Redis Pipeline 写扩散至粉丝 `Inbox`；大 V（`≥ 1000`，配 `1000/800` 双阈值滞回防抖）跳过推送，仅写自身 `Outbox`，避免写放大。
- **单次 Pipeline + 最大堆 K 路归并**：读侧 1 次 Pipeline 拉取 `1 Inbox + K Big-V Outboxes`，内存内用单个最大堆执行 `O(N log K)` K 路归并，按 `video_id` 去重（消除大 V 身份切换过渡期重复项）并以 `limit+1` 精确判定 `HasMore`；冷尾或 Redis 异常无缝降级 MySQL。
- **全链路压测与二次调优**：初版全链路压测发现关注流 QPS 停在 `1.88k`（每次回源 2 条 MySQL 查询且默认连接池过小导致高并发端口 `TIME_WAIT`）；随后为关注元数据引入 **L1(5s) / L2(60s±10% Jitter) / `singleflight`** 缓存（关注/取关主动失效），并调优 MySQL 连接池（`MaxIdle=50, MaxOpen=100`），使全链路 QPS 提升至 **`9.73k (5.2×)`**，P99 降至 **`4.47ms (-93.8%)`**。

### 2. 1 小时滑动窗口热榜与惊群消除
- **60 分钟桶滑动窗口**：按分钟划分 60 个 Redis ZSet 桶累计实时互动分，第 61 分钟前的旧桶自动排除与过期，实现自然降温。
- **双层防惊群**：Worker 每 20s 后台预聚合生成冻结快照，线上请求直接命中快照（在线 `ZUnionStore` 降为 `0`）；API 侧辅以 `singleflight` + Double Check 兜底，防止 Worker 异常导致快照失效时的缓存击穿。

### 3. 点赞削峰、单事务幂等与 16 分片计数
- **异步削峰与降级**：入口写入 RabbitMQ 削峰，MQ 不可用时自动降级直写 MySQL。
- **常规路径强一致**：将 `(video_id, account_id)` 唯一索引幂等与 `likes_count` / `popularity` 更新收口至单一 MySQL 事务（`ApplyLikeTx` / `ApplyUnlikeTx`），仅在首次落库提交成功后串行更新热度桶并失效缓存，消除半截提交导致的计数偏差与脏缓存。
- **热点写 16 分片缓冲**：针对爆款视频单行锁与单 Key 热点瓶颈，设计 `ShardedLikeCounter`（`account_id % 16` 分散写入 16 分片，TTL ±10% 抖动），读侧单次 `MGET` 汇总，刷库侧 Pipeline 批量 `GETDEL` 原子取值清空，将突发高频写收敛为周期 `1` 次 MySQL `UPDATE`。

### 4. Local Outbox 可靠发布与多级缓存底座
- **可靠事件发布**：发视频与写入本地消息表 `outbox_msgs` 同事务提交；`OutboxPoller` 使用 MySQL 8.0 `SELECT ... FOR UPDATE SKIP LOCKED` 实现多实例无锁竞争并发扫表，RabbitMQ 投递开启 `Publisher Confirm`，确认收妥后将消息状态置为 `sent`。
- **读链路底座**：水位线冷热分离（越过 Redis 窗口自动切 MySQL）、L1（本机内存）/ L2（Redis `MGET`）/ L3（MySQL）三级缓存漏斗、`(create_time, id)` 复合游标分页（消除深分页慢查询与同秒漏数据）、双 Token 有状态鉴权与 Redis Lua 固定窗口原子限流。

---

## 三、实测性能数据（均可本地复现）

### 1. 全链路 HTTP 压测（本地真实 `GIN_MODE=release` + JWT + Redis + MySQL）
> 测试条件：本机 20 并发、每接口 3 秒、0 报错、单次响应返回完整 20 条视频 JSON（约 5.4 KB）。

| 接口 | 优化前 QPS / P99 | 优化后 QPS / P99 | 收益 |
| :--- | :--- | :--- | :--- |
| `POST /feed/listByFollowing`（关注流推拉 + 元数据缓存） | 1,881.8 / 72.27ms | **9,729.8 / 4.47ms** | QPS **5.2×**，P99 **-93.8%** |
| `POST /feed/listLatest`（最新流 L1/L2/L3 + 复合游标） | 7,901.8 / 13.48ms | **8,697.8 / 11.27ms** | 连接池复用稳步提升 |
| `POST /feed/listByPopularity`（1 小时热榜快照） | 4,929.3 / 36.09ms | **5,320.6 / 41.65ms** | 稳态直读快照 |

### 2. Redis 核心读写路径并发基准（本地真实 Redis `127.0.0.1:6379`）

| 压测场景 | 基线（改造前） | 优化后 | 关键变化 |
| :--- | :--- | :--- | :--- |
| **关注流读合并**（50 普通 + 3 大 V，50 并发 × 500 请求） | 4,396.4 QPS / P99 24.40ms | **34,909.2 QPS / P99 2.12ms** | QPS **7.9×**，P99 **-91.3%** |
| **热榜 60 桶惊群**（18,000 条，100 并发 × 5 轮冷过期） | 在线合并 401 次 / P99 77.70ms | `singleflight` 5 次 (3.70ms) / 预聚合 **0 次 (2.07ms)** | 在线 `ZUnionStore` **401→0**，P99 **-97.3%** |
| **16 分片热点点赞计数**（100 并发，1,000 写 + 500 读 + 刷库） | — | 写 **45,397.3 QPS** / 读 **62,466.2 QPS** | 单轮突发写原子合并为 **1 次 `UPDATE`** |

**本地一键复现单元测试与 Redis 并发基准**：
```bash
cd backend
# 运行全部单元测试（基于 miniredis，无需外部依赖）
go test ./...

# 运行 live-Redis 并发基准测试（需本地 Redis 运行在 127.0.0.1:6379）
RUN_REDIS_BENCH=1 go test -v -count=1 -run "Benchmark" ./internal/feed ./internal/video
```

---

## 四、项目结构与快速启动

```text
backend/
├── cmd/
│   ├── main.go                 # API 进程入口
│   └── worker/main.go          # Worker 进程入口（Outbox / Like / Popularity / Timeline）
└── internal/
    ├── account/                # 账号与双 Token 有状态鉴权
    ├── db/                     # GORM 初始化与连接池配置
    ├── feed/                   # 推拉结合 Fanout / 最大堆 K 路归并 / L1-L2-L3 缓存 / 复合游标
    ├── http/                   # Gin 路由与中间件装配
    ├── middleware/             # JWT / Lua 原子限流 / RabbitMQ Topic+DLX / Redis Pipeline
    ├── social/                 # 关注关系与缓存失效
    ├── video/                  # 视频发布 / Outbox / 单事务点赞 / 60 桶热榜 / 16 分片计数
    └── worker/                 # 后台消费者与定时预聚合器
```

启动服务：
```bash
cd backend
# 1. 启动 API 进程
go run ./cmd/main.go
# 2. 启动 Worker 进程
go run ./cmd/worker/main.go
```

---

## 致谢

本项目基于开源项目 [LeoninCS/feedsystem_video_go](https://github.com/LeoninCS/feedsystem_video_go) 进行架构演进、并发一致性加固与全链路性能调优。
