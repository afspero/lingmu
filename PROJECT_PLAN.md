# 项目一：Go 高并发直播弹幕系统（`lingmu`）实战手册

> **目标周期**：第 1 ~ 2 周（2 周硬性封版）  
> **核心定位**：证明你的 **Go 高并发实时后端基本功**（长连接、广播优化、并发安全、中间件削峰、性能调优）  
> **技术栈**：Go + Gin + WebSocket + Redis (Pub/Sub / 限流 / 热缓存) + Kafka + MySQL + `pprof`

---

## 一、定位与差异化升级思路

参考 `charlesAcmen/live-stream-danmaku` 的骨架思路，但**不照搬原仓库**，重点补齐真实大流量直播间的 4 个工程难点：

1. **抗广播风暴**：房间内引入 **100ms 时间窗口批量聚合推送（Batching）**，将高频单条广播合并为批量帧发送。
2. **慢客户端背压隔离**：每个连接配独立带缓冲写通道，队列满时非阻塞丢弃普通弹幕或断开异常连接，绝不阻塞同房间其他观众。
3. **GC 与内存优化**：使用 `sync.Pool` 复用消息序列化缓冲，配合 `pprof` 对比优化前后的内存、GC 与 P99 延迟。
4. **风控与业务闭环**：Redis 令牌桶/滑动窗口限流 + AC 自动机敏感词过滤 + Redis 热缓存拉取进房历史弹幕。

---

## 二、系统架构图

```mermaid
flowchart LR
    Client["观众客户端 (WebSocket)"] --> Nginx["Nginx / 网关 (/ws & /api)"]
    Nginx --> Node1["Go 弹幕节点 A (Gin + WS Hub)"]
    Nginx --> Node2["Go 弹幕节点 B (Gin + WS Hub)"]

    Node1 --> Guard["限流 (Redis) + 敏感词 (AC 自动机)"]
    Guard --> Hub1["房间 Hub (100ms 聚合 + 背压通道)"]

    Node1 -- "实时同步 (Publish)" --> RedisPubSub["Redis Pub/Sub"]
    RedisPubSub -- "跨节点分发 (Subscribe)" --> Node2
    Node1 -- "热弹幕缓存" --> RedisCache["Redis List / ZSet"]

    Node1 -- "异步削峰写入" --> Kafka["Kafka (danmaku_events)"]
    Kafka --> Consumer["Go Consumer 服务 (批量消费 + 幂等)"]
    Consumer --> MySQL["MySQL (弹幕持久化表)"]
```

---

## 三、推荐目录结构

```text
lingmu/
├── cmd/
│   ├── server/main.go          # WebSocket 接入与广播服务入口
│   ├── consumer/main.go        # Kafka 消费端，批量落盘 MySQL
│   └── bench/main.go           # 高并发压测脚本（模拟 N 房间 M 客户端）
├── internal/
│   ├── config/                 # 配置加载
│   ├── api/                    # Gin 路由（/ws 升级入口、/api/history 历史弹幕）
│   ├── ws/                     # Client、Room、Hub、心跳检测、批量聚合与背压逻辑
│   ├── guard/                  # Redis 限流器 + AC 自动机敏感词过滤
│   ├── mq/                     # Kafka Producer / Consumer 封装
│   ├── cache/                  # Redis Pub/Sub 与热弹幕缓存
│   └── repo/                   # MySQL 批量写入与幂等去重
├── web/index.html              # 极简 HTML 测试页（发弹幕 / 切房间）
├── docker-compose.yml          # 一键起 MySQL + Redis + Kafka
├── DEVLOG.md                   # 踩坑与性能排查日志（面试故事素材库）
└── go.mod
```

---

## 四、核心存储与消息设计

- **MySQL 表 `danmaku_messages`**：
  - `id` (`BIGINT PK`), `msg_id` (`VARCHAR UNIQUE`, 用于 Kafka 消费幂等去重), `room_id` (`BIGINT`), `user_id` (`BIGINT`), `content` (`VARCHAR`), `color` (`VARCHAR`), `created_at` (`DATETIME`)
  - 联合索引：`idx_room_created (room_id, created_at DESC)`（支撑进房查询历史弹幕）
- **Redis Key 设计**：
  - 跨节点广播频道：`danmaku:pubsub:room:{room_id}`
  - 用户发言限流：`danmaku:ratelimit:{user_id}`（滑动窗口或 Lua 令牌桶）
  - 房间最近 100 条热弹幕：`danmaku:recent:{room_id}`（List，`LPUSH` + `LTRIM 0 99`）
- **Kafka Topic**：
  - `danmaku_events`（按 `room_id` 作为 Partition Key 保证同房间弹幕大致有序；Consumer 侧按 100 条或 500ms 批量落盘 MySQL）

---

## 五、搭积木式 14 天手搓清单

> **原则**：先跑通最小闭环再重构；每次只加 1 个新组件；每块验收后提交一次 `git commit`。

| 阶段 | 时间 | 本步任务（一次只加 1 个新积木） | 验收标准 |
| :--- | :--- | :--- | :--- |
| **积木 1** | Day 1 | 单文件 `main.go`：Gin `/ws` 升级 WebSocket，收发回显 | 两个浏览器标签页可连接并收到服务端回显 |
| **积木 2** | Day 2 | 内存 `Hub` + `Room` 管理（注册/注销/房间内广播） | 同房间 A 发消息 B 收到，不同房间隔离 |
| **积木 3** | Day 3 | 独立读/写协程 + 缓冲通道背压 + 心跳 Ping/Pong + 优雅断开 | 拔网线/关标签页无 Goroutine 泄漏；慢连接不卡房间 |
| **积木 4** | Day 4~5 | Docker 起 Redis：接入限流 + 历史热弹幕 + Pub/Sub 跨节点 | 同时起 8080 和 8081 两实例，跨端口互通弹幕 |
| **积木 5** | Day 6~7 | Docker 起 Kafka + MySQL：异步发 Kafka + Consumer 批量幂等入库 | 停掉 MySQL 时弹幕仍流畅，重启后数据无丢失无重复 |
| **积木 6** | Day 8~10 | 升级亮点：100ms 批量聚合广播 + `sync.Pool` + AC 自动机敏感词 | 单元测试覆盖敏感词与聚合逻辑，高频弹幕合并推送 |
| **积木 7** | Day 11~14 | 写压测工具 `cmd/bench` + `pprof` 火焰图排查与优化 + 整理报告 | 产出优化前后对比表（连接数、QPS、P99、内存、GC）并封版 |

> **硬性截止线**：第 14 天结束时必须封版收口，立刻转入 `agent-manim` 项目，避免挤占核心 Agent 项目的开发时间。

---

## 六、同步配套任务（算法 + 八股 + 踩坑记录）

### 1. 日常时间分配
- **75%**：手搓本项目（核心主线）
- **15%（~1 小时）**：用 Python 刷完 LeetCode Hot 100 剩余 24 题（2 周正好收官）
- **10%（~30~45 分钟）**：睡前只看**当天项目刚用到的**八股原理

### 2. 本项目顺手消化的面试八股
- **Go**：GMP 调度模型、GC 三色标记与 `sync.Pool`、Channel 底层、Mutex 饥饿模式、Goroutine 泄漏排查（`pprof`）
- **网络**：HTTP Upgrade 握手（`101 Switching Protocols`）、TCP 粘包与心跳保活、IO 多路复用（`epoll`）
- **中间件**：Redis Pub/Sub 局限性与持久化、缓存穿透/击穿/雪崩、Kafka 削峰/分区有序/至少一次+幂等消费、MySQL 联合索引与批量插入优化

### 3. Go 必练 15 道经典并发手写题（穿插练习，二月前敲熟）
1. 两个 Goroutine 交替打印奇偶数（Channel / WaitGroup）
2. 三个 Goroutine 顺序交替打印 ABC 10 次
3. 限制最大并发数 N 的 Worker Pool（任务分发与结果收集）
4. 多路 RPC 并发请求聚合 + 全局超时取消（`context.WithTimeout`）
5. 多路并发请求取最快结果并立即取消其余请求（Hedged Request）
6. 线程安全的定时过期内存缓存
7. 线程安全的 LRU Cache
8. 手写简化版 `singleflight`（防缓存击穿合并请求）
9. 手写令牌桶限流器
10. 手写滑动窗口限流器
11. 多生产者-多消费者模型（优雅关闭不 panic）
12. 手写简化版带并发上限的 `errgroup`
13. 无缓冲 / 有缓冲 Channel 死锁场景排查
14. 利用 `sync.Once` 实现懒加载线程安全单例
15. 模拟带续期机制的分布式锁看门狗（`context` 退出）

---

## 七、复盘与简历量化模板

### 1. 封版复盘 4 步法（第 7~8 周复习用）
1. **白板讲架构**：关掉代码，3 分钟口述“一条弹幕从发出到落库的完整链路”。
2. **选型拷问**：为什么实时广播用 Redis Pub/Sub、落盘用 Kafka？为什么批量聚合选 100ms？慢客户端为什么丢弃而不阻塞？
3. **翻看 `DEVLOG.md`**：提炼 2~3 个真实排查故事（现象 → 排查工具 → 根因 → 修复效果）。
4. **10 倍流量推演**：单房间 100 万人同时在线时哪先崩，如何分级降级与水平扩容？

### 2. 简历子弹点参考（写完后填入真实压测数据）
- **高并发连接与广播优化**：基于 Gin + WebSocket 设计多房间 Hub 架构，引入 **100ms 时间窗口批量聚合推送**与 **`sync.Pool` 序列化缓冲复用**解决热点大房间广播风暴；通过独立带缓冲写通道与非阻塞丢弃策略实现慢客户端背压隔离。
- **跨节点同步与削峰落盘**：采用 **Redis Pub/Sub** 实现多节点低延迟实时分发，结合 **Kafka + 批量幂等消费**实现弹幕异步落盘 MySQL，在数据库抖动与突发流量下保障核心链路不阻塞。
- **风控与性能调优**：基于 Redis 滑动窗口实现用户发言限流，集成 AC 自动机完成毫秒级敏感词过滤；自研压测工具并借助 **`pprof`** 定位锁竞争与内存分配热点，最终单机支撑 **`[待填]` 万长连接**、广播吞吐提升至 **`[待填]` 万 QPS**，P99 延迟从 **`[待填]ms` 降至 `[待填]ms`**。

### 3. 封版验收 Checklist
- [ ] 核心 WS 连接、房间广播、心跳保活、断线无 Goroutine 泄漏跑通
- [ ] Redis 跨节点广播 + 限流 + 热弹幕、Kafka 异步批量幂等落库 MySQL 跑通
- [ ] 100ms 批量推送 + 慢客户端背压 + `sync.Pool` + AC 自动机敏感词实现完成
- [ ] 有一份自己跑出的压测与 `pprof` 优化前后对比数据写入 README
