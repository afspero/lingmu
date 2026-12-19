# `lingmu` 每日手搓任务清单

> 每天的任务都在这里累加保留，方便你边敲代码边勾选验收，也方便后期复盘。

---

## Day 1：单文件跑通 Gin + WebSocket 回显闭环

**目标文件**：`cmd/server/main.go`

- [x] **TODO 1**：定义 `websocket.Upgrader`（`CheckOrigin` 先返回 `true`，允许本地调试）
- [x] **TODO 2**：初始化 `gin.Default()`，注册两个路由：
  - `GET /`：返回 `web/index.html`（推荐 `c.File("web/index.html")`）
  - `GET /ws`：调用 `upgrader.Upgrade(c.Writer, c.Request, nil)` 升级为 WebSocket 连接
- [x] **TODO 3**：升级成功后 `defer conn.Close()`，循环执行：
  - `msgType, msg, err := conn.ReadMessage()`
  - 读出错时打印日志并 `break`
  - 原样回显：`conn.WriteMessage(msgType, msg)`
- [x] **TODO 4**：启动服务（`air` 或 `go run ./cmd/server`），用 `http://localhost:8080` 或 Apifox 验证握手 `101` 与消息回显
- [ ] **收尾**：`[Review]` 过一遍代码细节并提交第一个 `git commit`

---

## Day 2：内存 `Hub` + `Room` 管理（注册 / 注销 / 房间隔离广播）

**目标**：同房间内 A 发消息 B 实时收到，不同房间完全隔离。

### 第一步：手搓 `internal/ws` 四个文件

- [x] **1. `internal/ws/message.go` — 定义弹幕消息协议**
  - 定义 `Message` 结构体，JSON tag 与 `web/index.html` 对齐：`room_id`、`user_id`、`content`、`color`、`sent_at`（可选补 `created_at`）。
  - 推荐在服务端反序列化并校验 `Content` 非空、强制覆盖 `RoomID`/`UserID`（防伪造）后再序列化广播。

- [x] **2. `internal/ws/client.go` — 定义 `Client` 连接封装**
  - 字段：`Conn *websocket.Conn`、`RoomID int64`、`UserID int64`、`Room *Room`。
  - 构造函数：`NewClient(conn *websocket.Conn, roomID, userID int64, room *Room) *Client`。

- [x] **3. `internal/ws/room.go` — 定义 `Room` 事件循环**
  - 字段：`id int64`、`clients map[*Client]struct{}`、`register chan *Client`、`unregister chan *Client`、`broadcast chan []byte`（建议给一定缓冲，如 `256`）。
  - `NewRoom(id int64) *Room`：初始化 map 和 3 个 channel。
  - `(r *Room) Run()`：独立 goroutine 中运行 `for { select { ... } }`：
    - `register`：把 `client` 写入 `r.clients`，打印在线人数日志。
    - `unregister`：若 `client` 存在则 `delete` 并关闭连接。
    - `broadcast`：遍历 `r.clients` 逐个 `WriteMessage(websocket.TextMessage, msg)`；写入失败则清理该连接。
  - 对外暴露方法：`Register(c *Client)`、`Unregister(c *Client)`、`Broadcast(msg []byte)`。

- [x] **4. `internal/ws/hub.go` — 定义 `Hub` 多房间管理器**
  - 字段：`mu sync.RWMutex`、`rooms map[int64]*Room`。
  - `NewHub() *Hub`：初始化 `rooms`。
  - `(h *Hub) GetOrCreateRoom(roomID int64) *Room`：用 **读写锁 Double-Check** 套路：
    1. `RLock()` 查 `h.rooms[roomID]`，存在直接 `RUnlock()` 返回；
    2. 不存在则释放读锁，改加写锁 `Lock()` + `defer Unlock()`；
    3. 再查一次 `h.rooms[roomID]`（防并发重复创建）；
    4. 仍不存在则 `NewRoom(roomID)` 存入 map，并 `go room.Run()` 启动房间协程。

### 第二步：改造 `cmd/server/main.go` 接入 `Hub`

- [x] **TODO 1**：在 `main()` 创建 `hub := ws.NewHub()`，注入到 `handleWebSocket`（闭包或结构体方法）。
- [x] **TODO 2**：解析查询参数 `c.Query("room_id")`、`c.Query("user_id")`（`strconv.ParseInt`，非法返回 `400`）。
- [x] **TODO 3**：WS 升级成功后：
  - `room := hub.GetOrCreateRoom(roomID)`
  - `client := ws.NewClient(conn, roomID, userID, room)`
  - `room.Register(client)` + `defer room.Unregister(client)`
- [x] **TODO 4**：读循环中把原来的回显改为调用 `room.Broadcast(...)`。

### 第三步：Day 2 验收标准

- [ ] 打开 **3 个** `http://localhost:8080` 标签页，右上角模式切到 **「JSON (Day 2+)」**：
  - 标签 A、B 进房间 `1001`，标签 C 进房间 `1002`
  - **验收 1**：A 发消息，A 和 B 都收到并飘屏，C 完全收不到
  - **验收 2**：关闭 B 的标签页，A 再发消息不报错、服务端日志显示房间在线人数减 1
- [ ] 用 `go run -race ./cmd/server` 跑一遍上述流程，确认无 `DATA RACE` 警告
- [ ] 发 **`[Review]`** 做 Code Review + 面试小拷问，然后 `git commit`

### Day 2 思考题（为 Day 3 埋伏笔）

1. 为什么 `Room.Run()` 操作 `r.clients` 这个 map 不需要加 `sync.Mutex`？
2. `handleWebSocket` 调 `ReadMessage()`、`Room.Run()` 调 `WriteMessage()`，是否满足 `gorilla/websocket` 的并发安全要求？
3. 如果房间里有一个网络极慢的观众，`Room.Run()` 直接调用 `c.Conn.WriteMessage()` 会导致什么问题？
4. 如果一个房间所有人都退出了，空房间和它的 `Room.Run()` goroutine 一直留在内存里怎么办？

---

## Day 3：读写双协程 + 慢客户端背压隔离 + 心跳保活 + 优雅断开防泄漏

> 从 Day 3 开始切换到 **「主程级 Vibe 模式」**：下面只列**需求与验收标准**，不提前剧透实现细节。由你先拍板架构决策，我挑刺确认后再按你的设计一起落地！

### 核心需求

1. **读写分离 + 背压隔离**：
   - 单个慢客户端（网络卡顿、不读消息）绝不能阻塞 `Room.Run()` 或拖慢同房间其他正常观众的弹幕接收。
   - 保证同一 `websocket.Conn` 的写操作永远串行（不违背 `gorilla/websocket` 并发写限制）。
2. **心跳保活（Ping / Pong）与超时踢人**：
   - 客户端异常断网（拔网线、杀进程，TCP 没发 FIN 包）时，服务端能通过心跳超时自动识别并清理该连接，不能永久挂死。
   - 限制单条弹幕最大字节数（防恶意发 100MB 垃圾包打爆内存）。
3. **优雅断开与零 Goroutine 泄漏**：
   - 无论客户端正常断开、异常断网、还是被服务端因背压/超时踢掉，该连接对应的读/写协程都必须全部正常退出，且不能出现 `panic: send on closed channel` 或 `DATA RACE`。
   - 挂载 `net/http/pprof`（或独立端口/路由），能实时观测 Goroutine 数量。
   - *(进阶可选)* 房间所有人都退出后，自动回收空房间与 `Room.Run()` 协程（注意处理“空房间刚要销毁又有新人进来”的竞态！）。

### 验收标准

- [x] 挂载 `/debug/pprof/goroutine?debug=1`：压入 50 个连接发弹幕 → 全部断开，等待数秒后 Goroutine 数回到初始基线（实测 `baseline=3 → after=3`，零泄漏）。
- [x] 慢客户端测试：房间内有 1 个连上后**完全不读消息**的慢客户端，另一个正常客户端狂发 400 条弹幕，正常客户端 12.7ms 流畅收完，不卡顿。
- [x] 自动化并发测试 `go test -v -count=3 ./...` 连续 3 轮全绿（含房间隔离、防伪造、背压、50 并发防泄漏、心跳超时踢人）。
- [ ] 提交 `git commit` 并在 `DEVLOG.md` 记录至少 1 条 Day 3 并发设计或排坑心得。

---

## Day 4~5：Docker 起 Redis（热弹幕缓存 + 发言限流 + Pub/Sub 跨节点互通）

**目标**：让弹幕服务具备**水平扩展（多节点互通）**、**防刷屏限流**、**进房拉取最近 100 条历史弹幕**三大生产能力。

### 核心设计（对照 `PROJECT_PLAN.md`）

1. **基础设施与配置**
   - `docker-compose.yml`：一键启动 `redis:7-alpine`（后续 Day 6 再追加 MySQL + Kafka）。
   - `cmd/server` 支持命令行参数或环境变量配置监听端口与 Redis 地址（例如 `-port :8080`、`-port :8081`），方便本机同时起两个节点验证跨节点互通。
2. **Redis Key 设计**
   - 热弹幕缓存：`danmaku:recent:{room_id}`（Redis `List`，写入用 `LPUSH` + `LTRIM 0 99`，读取用 `LRANGE 0 99`）
   - 用户发言限流：`danmaku:ratelimit:{user_id}`（Lua 滑动窗口 / 令牌桶，例如单用户每 3 秒最多发 5 条，原子执行无并发穿透）
   - 跨节点广播频道：`danmaku:pubsub:room:{room_id}`
3. **三块积木顺序接入**
   - [x] **积木 4A — 热弹幕缓存 + `/api/history`**：发弹幕时异步/顺手写入 Redis List，提供 `GET /api/history?room_id=1001&limit=50` 供前端进房拉取最近历史弹幕。
   - [x] **积木 4B — Redis Lua 限流器（`internal/guard/ratelimit.go`）**：在 `handleMessage` 广播前调用 `Allow(ctx, userID)`，超频时拦截并只给该发送者返回限流提示（不广播给全房）。
   - [x] **积木 4C — Redis Pub/Sub 跨节点广播（`internal/cache/pubsub.go`）**：
     - 房间有本地客户端时，节点订阅 `danmaku:pubsub:room:{room_id}`；房间空置回收时取消订阅（防订阅泄漏）。
     - 收到合规弹幕后，只 `Publish` 到 Redis 频道，由订阅回调收到后再调本地 `room.Broadcast(payload)`（避免同节点重复广播两次）。

### 验收标准

- [x] Docker 成功拉起 Redis，服务启动时自动 `PING` 校验连通性。
- [x] **热弹幕验收**：发几条弹幕后刷新页面或请求 `GET /api/history?room_id=1001`，能按时间顺序看到历史弹幕。
- [x] **限流验收**：在页面点「连发 10 条」，前 N 条正常广播，超频部分被拦截且不广播给其他人。
- [x] **跨节点验收**：同时启动 `:8080` 和 `:8081` 两个服务实例，浏览器 A 连 `:8080` 房间 `1001`、浏览器 B 连 `:8081` 房间 `1001`，A 发弹幕 B 毫秒级收到！
- [ ] 补齐 `DEVLOG.md` 记录（代码与单测已提交 `87f1c13`）。

---

## Day 6~7：Docker 起 Kafka + MySQL（`franz-go` 异步削峰 + `GORM` 批量幂等落库）

**目标**：解耦「实时弹幕广播」与「MySQL 持久化」——数据库抖动或宕机时弹幕收发完全不受影响，恢复后积压弹幕自动落盘且**不丢、不重**。

**技术选型**：
- Kafka：`apache/kafka:3.9.0`（KRaft 单节点，免 ZooKeeper）+ `github.com/twmb/franz-go/pkg/kgo`
- MySQL：`mysql:8.4` + `gorm.io/gorm` + `gorm.io/driver/mysql` + `gorm.io/gorm/clause`（`OnConflict{DoNothing: true}` 生成 `INSERT IGNORE` / 冲突忽略）

### 四块积木顺序接入

- [x] **积木 5A — 基础设施与依赖就绪**
  - `docker-compose.yml` 追加 `mysql:8.4`（宿主机端口 `3307`）+ `apache/kafka:3.9.0`（3 分区 `danmaku_events`）。
  - 安装 Go 依赖：`github.com/twmb/franz-go/pkg/kgo`、`gorm.io/gorm`、`gorm.io/driver/mysql`、`github.com/google/uuid`。
- [x] **积木 5B — 消息唯一 ID（`internal/ws/message.go`）+ Kafka Producer（`internal/mq/producer.go`）**
  - `ws.Message` 新增 `MsgID string`（服务端统一生成 UUID v7，防伪造，作为全链路幂等键）。
  - 封装 `mq.Producer`（基于 `kgo.Client`）：调用 `Produce` **异步非阻塞**发送至 `danmaku_events`，以 `room_id` 字符串作为 `Record.Key` 保证同房间落入同一分区（分区内有序）。
  - 通过 `EventPublisher` 接口注入 `ws.Hub`，合规弹幕在 `Publish` 的同时异步投递 Kafka，MQ 抖动只记错误日志绝不阻塞广播；服务退出时优雅 `Flush` + `Close`。
- [x] **积木 5C — MySQL Model 与批量幂等仓储（`internal/repo/danmaku.go`）**
  - 定义 `DanmakuRecord` GORM Model，表名 `danmaku_messages`：
    - `ID` (`BIGINT PK AutoIncrement`)、`MsgID` (`VARCHAR(64) UNIQUE`)、`RoomID`、`UserID`、`Content`、`Color`、`CreatedAt` (`DATETIME(3)`)
    - 联合索引：`idx_room_created (room_id, created_at DESC)`
  - 启动时执行 `AutoMigrate` + 配置连接池（`MaxOpenConns=50` / `MaxIdleConns=10` / `ConnMaxLifetime=30m`）。
  - 提供 `BatchInsertIgnore(ctx, records)`：用 `clause.OnConflict{Columns: []clause.Column{{Name: "msg_id"}}, DoNothing: true}` 实现单条 SQL 批量幂等写入。
- [x] **积木 5D — 独立消费端（`cmd/consumer/main.go`）+ 优雅关闭 + Redis 未命中回源 MySQL**
  - 基于 `franz-go` 消费组（`ConsumerGroup("danmaku-mysql-writer")` + `DisableAutoCommit()` 手动提交 Offset）。
  - 维护内存批次缓冲：攒满 **100 条** 或距离首批到达满 **500ms** 触发一次 `BatchInsertIgnore`，落库成功后调用 `CommitUncommittedOffsets`（至少一次消费 + `msg_id` 唯一索引 = 最终精确一次）。
  - MySQL 写入失败时**不提交 Offset**，做指数退避重试，等 MySQL 恢复后自动续写。
  - 监听 `SIGINT/SIGTERM`：停止拉取、flush 缓冲区剩余消息并提交 Offset 后再退出。
  - `/api/history` 已通过 `FallbackHistoryReader` 支持 Redis 未命中时回源 MySQL 并回填缓存。

### 验收标准

- [ ] `docker compose ps` 显示 `redis`、`mysql`、`kafka` 全部 `healthy`。
- [ ] **正常链路验收**：同时启动 `cmd/server` 和 `cmd/consumer`，页面发几条弹幕，查 MySQL `danmaku_messages` 表能看到对应记录且 `msg_id` 唯一。
- [ ] **削峰与故障演练验收（核心！）**：
  1. 执行 `docker compose stop mysql` 模拟数据库宕机；
  2. 在直播间继续狂发 20 条弹幕，确认前端实时收发完全流畅不报错；
  3. 执行 `docker compose start mysql` 恢复数据库；
  4. 等待数秒查库，确认宕机期间发出的 20 条弹幕全部自动落库，**无丢失、无重复**。
- [ ] 补齐 Producer/Consumer/Repo 单元测试（含幂等去重测试）与 `DEVLOG.md` 记录，提交 `git commit`。

---

## Day 8~10：高并发升级亮点（AC 自动机敏感词 + 100ms 批量聚合广播 + `sync.Pool` 缓冲复用）

**目标**：攻克热点大直播间三大生产难点——**毫秒级风控脱敏**、**抗广播风暴（100ms 批量聚合推送）**、**降低高频广播 GC 压力（`sync.Pool` 引用计数帧复用）**。

### 三块积木顺序接入

- [x] **积木 6A — AC 自动机敏感词过滤（`internal/guard/sensitive.go`）**
  - 实现基于 Trie + BFS 失败指针的 Aho-Corasick 自动机，支持中文/Unicode `rune` 匹配、忽略大小写、重叠词最长覆盖替换为 `*`。
  - 无敏感词快路径零堆分配（0 allocs/op），词库构建后只读并发安全无锁。
  - 通过 `ws.ContentFilter` 接口注入 `Hub`/`Client`，在广播、Redis 历史缓存与 Kafka 落盘之前统一脱敏。
- [x] **积木 6B — 100ms 时间窗口批量聚合广播（`internal/ws/room.go`）**
  - 在 `Room.Run()` 引入懒启动单次定时器（空房/静默房间 `timerC == nil` 零空转开销），攒满 **64 条**或等待满 **100ms** 合并推送。
  - 单条消息保持 `{...}` 零开销直发，多条消息合并为 JSON 数组帧 `[{...},{...}]`（前端 `web/index.html` 已原生兼容），大幅降低系统调用次数。
  - `Hub` 支持 `SetBatchConfig(window, maxSize)`（`window <= 0` 可关闭批处理，方便 Day 11~14 压测对比优化前后数据）。
- [x] **积木 6C — `sync.Pool` 引用计数广播帧复用（`internal/ws/pool.go`）**
  - 批量聚合拼帧时从 `sync.Pool` 复用底层 `[]byte` 缓冲，通过原子引用计数（`Retain` / `Release`）在所有 `Client.WritePump` 发送完成后归还缓冲池（超大帧不归还防内存滞留），杜绝并发写-读数据竞争。
- [x] **服务端接线与全量验证（`cmd/server/main.go` + 单测/基准测试）**
  - `cmd/server` 增加 `-batch-window`、`-batch-size`、`-sensitive-words` 参数并默认启用敏感词过滤与 100ms 批量广播。
  - 补齐 AC 自动机单测/基准测试、房间批量聚合与 `sync.Pool` 并发单测/基准测试、`cmd/server` 端到端集成测试，通过 `go test -race ./...` 验证。

### 验收标准

- [x] AC 自动机单元测试全绿（中文/英文大小写/重叠敏感词/无命中零分配），基准测试显著领先朴素逐词扫描。
- [x] 批量聚合广播单元测试全绿（单条对象直发、多条窗口合并为 JSON 数组、满批提前刷出、零定时器和协程泄漏）。
- [x] 全量单元/集成测试通过（`go test -count=1 ./...` 5 个测试包全绿，Windows 无 CGO 环境未启用 `-race`，32 并发池化复用测试与 2000 并发压测零损坏零泄漏）。
- [x] 基准测试量化对比 `sync.Pool` 复用前后的内存分配次数（`12,288 B/op, 1 allocs/op` → `0 B/op, 0 allocs/op`），已记录到 `DEVLOG.md` 与 `README.md`。

---

## Day 11~14：自研压测工具 `cmd/bench` + `pprof` 剖析 + 架构图与封版

- [x] **积木 7A — 多房间高并发压测与指标采集工具（`cmd/bench/main.go`）**
  - 支持 `-mode=server`（独立纯 WS 被测节点 + `/debug/stats` + `/debug/pprof`）与 `-mode=client`（高并发建连、可控发压、帧压缩比与 P50/P95/P99 延迟分片统计、自动抓取 CPU/Heap Profile）。
  - 零改动任何现有生产业务代码。
- [x] **积木 7B — 优化前后对比压测、2000 并发零泄漏验证与 `pprof` 热点分析**
  - 热点风暴（600 并发）：Delivery QPS `31.8万 → 195.6万 msg/s`（6.14×），送达率 `85.58% → 100.00%`，P99 `4,105ms → 73ms`（56×），下行帧压缩至 `63.96 条/帧`。
  - 规模验证（2,000 并发）：262ms 全部建连，32 万条 100% 送达，GC 总停顿 `0.53ms`，Goroutine `6 → 4026 → 6` 零泄漏。
  - `pprof` 证实 66.95% CPU 在内核 TCP I/O，`batchFramePool` 仅占 1.87% `alloc_space`。
- [x] **积木 7C — 全套文档与可视化封版**
  - 同步更新宏观/微观架构图（`macro_architecture.html`、`architecture_diagram.html`、`docs/*.svg`）、`README.md` 与 `DEVLOG.md`。
