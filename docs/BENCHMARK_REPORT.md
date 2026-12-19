# lingmu 性能测试指标全解析报告

> 本文档汇总本项目全部压测、微基准测试（Benchmark）、`pprof` 剖析与并发验收的**真实实测数据**，并逐一拆解：**每个指标代表什么、数值怎么算出来的、优化后为什么上升/为什么下降、以及背后的架构权衡（Trade-off）与后续调优方向**。

---

## 一、测试环境与复现方式

| 项目 | 配置 |
| :--- | :--- |
| **操作系统** | Windows 11 (amd64) |
| **CPU** | Intel Core i7-10870H @ 2.20GHz（8 核 16 逻辑线程） |
| **Go 版本** | `Go 1.27.3` |
| **测试架构** | 双独立 OS 进程（`cmd/bench -mode=server` 被测节点 vs `cmd/bench -mode=client` 发压端），走真实本机回环 TCP WebSocket 连接，服务端与客户端内存/GC/Goroutine 完全隔离 |
| **被测业务链** | Gin `/ws` 升级 → `ReadPump` → AC 自动机敏感词过滤（内置词库）→ UUID v7 生成 & JSON 序列化 → `Room.Run()` 广播/批处理 → `WritePump` 写网卡 |

### 一键复现命令

```bash
# 1. 全量功能与并发单测（27 项）
go test -v -count=1 ./...

# 2. 微基准测试（AC 自动机 & sync.Pool 帧复用）
go test -bench . -benchmem -run NONE ./internal/guard ./internal/ws

# 3. 广播风暴 A/B 对照压测（先启 server，再启 client）
# 优化前（关闭批处理）：
go run ./cmd/bench -mode=server -addr=127.0.0.1:18081 -batch-window=0
go run ./cmd/bench -mode=client -url=ws://127.0.0.1:18081/ws -stats-url=http://127.0.0.1:18081/debug/stats -rooms=3 -clients=200 -senders=10 -interval=2ms -duration=5s

# 优化后（100ms/64条 批量聚合 + sync.Pool 引用计数复用）：
go run ./cmd/bench -mode=server -addr=127.0.0.1:18082 -batch-window=100ms -batch-size=64
go run ./cmd/bench -mode=client -url=ws://127.0.0.1:18082/ws -stats-url=http://127.0.0.1:18082/debug/stats -rooms=3 -clients=200 -senders=10 -interval=2ms -duration=5s

# 4. 单机 14,000 并发长连接探顶与零泄漏验证（Windows 默认 16,384 临时端口上限内）
go run ./cmd/bench -mode=server -addr=127.0.0.1:18098 -batch-window=100ms -batch-size=64
go run ./cmd/bench -mode=client -url=ws://127.0.0.1:18098/ws -stats-url=http://127.0.0.1:18098/debug/stats -rooms=140 -clients=100 -senders=1 -interval=100ms -duration=4s -dial-conc=80

# 5. 2,200 万条级 / 220 万+ QPS 持续 10 秒广播风暴压测
go run ./cmd/bench -mode=server -addr=127.0.0.1:18092 -batch-window=100ms -batch-size=64
go run ./cmd/bench -mode=client -url=ws://127.0.0.1:18092/ws -stats-url=http://127.0.0.1:18092/debug/stats -rooms=4 -clients=300 -senders=10 -interval=2ms -duration=10s -dial-conc=80

# 6. 真全链路压测（连 Docker Redis 7 + Kafka 3.9，支持逗号分隔多节点跨服 Pub/Sub）
go run ./cmd/bench -mode=server -addr=127.0.0.1:18097 -batch-window=100ms -batch-size=64 -redis=localhost:6379 -kafka=localhost:9092
go run ./cmd/bench -mode=client -url=ws://127.0.0.1:18097/ws -stats-url=http://127.0.0.1:18097/debug/stats -rooms=4 -clients=300 -senders=10 -interval=12ms -duration=6s -dial-conc=80

# 7. 100 万条真实 Kafka 3.9 异步生产 + 3 并发 Consumer 幂等落盘 MySQL 8.4 极限压测
go run ./cmd/bench -mode=kafka -kafka=localhost:9092 -kafka-msgs=1000000 -kafka-workers=16 -consumers=3 -batch-size=500 -flush=200ms -cleanup=true
```

---

## 二、热点大房间广播风暴 A/B 对比（核心指标全拆解）

### 1. 原始实测数据总表

**场景 A（重载广播风暴）**：`3 房间 × 200 观众 = 600 长连接`，每房 10 个发言人每 `2ms` 持续发压 5 秒。

| 指标名称 | 优化前（Batch OFF, `0ms`） | 优化后（Batch ON, `100ms/64条 + sync.Pool`） | 变化趋势 | 变化幅度 |
| :--- | :---: | :---: | :---: | :---: |
| **建连成功率 / 耗时 (`Dial`)** | `600/600`（`87ms`，0 错） | `600/600`（`91ms`，0 错） | 持平 | 100% 成功 |
| **上行发送总量 / 速率 (`Upstream Sent`)** | `9,627` 条（`1,862 msg/s`） | **`48,995` 条（`9,782 msg/s`）** | ⬆️ 暴涨 | **5.25×** |
| **下行扇出送达总量 (`Fan-out Received`)** | `1,647,831` 条（理论 `1,925,400`） | **`9,799,000` 条（理论 `9,799,000`）** | ⬆️ 暴涨 | **5.95×** |
| **消息送达率 (`Delivery Rate`)** | `85.58%`（丢弃 `277,569` 条） | **`100.00%`（0 丢失）** | ⬆️ 拉满 | **+14.42pp** |
| **广播分发吞吐 (`Delivery QPS`)** | `318,663 msg/s` | **`1,956,310 msg/s`** | ⬆️ 暴涨 | **6.14×** |
| **WS 下行帧总数 (`WS Frames Recv`)** | `1,647,831` 帧 | **`153,200` 帧** | ⬇️ 骤降 | **-90.7%** |
| **单帧平均弹幕数 (`msgs/frame`)** | `1.00` 条/帧 | **`63.96` 条/帧** | ⬆️ 暴涨 | **63.96×** |
| **平均端到端延迟 (`Latency Avg`)** | `1,256.7 ms` | **`28.7 ms`** | ⬇️ 暴降 | **-97.7%（43.8×）** |
| **中位延迟 (`P50`)** | `979 ms` | **`26 ms`** | ⬇️ 暴降 | **-97.3%（37.7×）** |
| **尾部延迟 (`P95` / `P99` / `Max`)** | `3,323` / `4,105` / `5,502 ms` | **`58` / `73` / `153 ms`** | ⬇️ 暴降 | **P99 降 98.2%（56×）** |
| **服务端累计堆分配 (`Server Alloc`)** | `+20.58 MB`（`+138,801` 次） | `+70.35 MB`（`+758,722` 次） | ⬆️ 绝对量升 | *因总送达量翻 5.95×* |
| **每百万条弹幕堆分配（归一化）** | `12.49 MB / 百万条` | **`7.18 MB / 百万条`** | ⬇️ 显著下降 | **-42.5%** |
| **峰值堆占用 (`Peak Heap`)** | `18.57 MB` | `22.97 MB` | 微升 | 吞吐 6× 下仅增 4.4MB |
| **GC 次数 / 总 STW 停顿** | `+4` 次（`2.48 ms`） | `+9` 次（`5.44 ms`） | ⬆️ 绝对量升 | *按百万条计 STW 降 63%* |
| **每百万条弹幕 GC STW（归一化）** | `1.50 ms / 百万条` | **`0.55 ms / 百万条`** | ⬇️ 显著下降 | **-63.3%** |
| **活跃房间回收 (`Server Rooms`)** | `3 → 0` | **`3 → 0`** | 归零 | 零残留 |
| **协程基线 (`Server Goroutines`)** | `6 → 1209 → 6` | **`6 → 1209 → 6`** | 严格归零 | 零泄漏 |

> **补充对照：场景 A-Light（中轻载场景，`5 房 × 100 人 = 500 连接`，每房 5 人每 `15ms` 发言）**
> - 优化前（`0ms`）：Delivery QPS `166,186 msg/s`，`999,700` 帧（`1.00 条/帧`），延迟 `Avg=7.0ms / P50=8ms / P99=14ms`。
> - 优化后（`100ms/64条`）：Delivery QPS `166,188 msg/s`，`28,500` 帧（`35.09 条/帧`，**帧数降 97.1%**），延迟 `Avg=61.8ms / P50=62ms / P99=113ms`。

---

### 2. 每个指标深度解读（是什么 + 为什么升 / 为什么降）

#### (1) `Dial` — 并发建连成功率与耗时
- **含义**：压测端并发完成 TCP 三次握手 + HTTP `101 Switching Protocols` WebSocket 协议升级的连接数与总耗时。
- **为什么表现稳定（600 连接 ~90ms，0 错误）**：服务端 `/ws` 入口无重阻塞逻辑，`Hub.GetOrCreateRoom` 使用 `sync.RWMutex` Double-Check，绝大多数进房只走读锁快路径。

#### (2) `Upstream Sent` — 上行发送速率（`1,862 → 9,782 msg/s`，⬆️ 5.25×）
- **含义**：压测端每秒成功发送给服务端的原始弹幕条数。
- **为什么优化前这么低、优化后暴涨 5.25×？**
  - 优化前每条上行弹幕要扇出 `200` 次独立 `WriteMessage` 系统调用；本机 16 核被海量的内核态/用户态切换和 600 个客户端的读循环占满，TCP 缓冲区迅速背压，导致发压端的 `WriteMessage` 也频繁阻塞，实际发压速率被拖垮到 `1,862 msg/s`。
  - 开启 100ms 批量聚合后，下行系统调用骤降 **90.7%**，CPU 和内核网络栈瞬间释放，上行发压端得以全速跑到 `9,782 msg/s`。

#### (3) `Fan-out Received` & `Delivery Rate` — 扇出送达总数与送达率（`85.58% → 100.00%`，⬆️ +14.42pp）
- **含义**：
  $$\text{理论应收总数} = \text{上行发送条数} \times \text{单房观众数}$$
  $$\text{Delivery Rate} = \frac{\text{全房观众实际收到弹幕总数}}{\text{理论应收总数}} \times 100\%$$
- **为什么优化前丢了 14.42%，优化后 100.00% 零丢失？**
  - 每个连接在 [client.go](file:///e:/project/live-house/internal/ws/client.go#L23) 里的异步写通道容量为 **`clientSendBufSize = 256` 帧**。
  - **优化前（1 条 = 1 帧）**：通道最多只能暂存 **256 条**弹幕；广播风暴下 `WritePump` 逐条写网卡赶不上投递速度，通道很快被打满，`Room.fanout` 触发 `select + default` 慢客户端背压丢弃保护（保护服务不 OOM、不阻塞，但牺牲了 14.42% 溢出弹幕）。
  - **优化后（64 条 = 1 帧）**：同样 `256` 格通道容量，一格装 64 条，瞬间等价于可缓冲 **`256 × 64 = 16,384` 条弹幕**（缓冲能力放大 **64 倍**），且 `WritePump` 写一次就消化 64 条，队列几乎永远不会满，因此 979.9 万条弹幕 **100.00% 全部送达**。

#### (4) `Delivery QPS` — 下行广播分发吞吐（`318,663 → 1,956,310 msg/s`，⬆️ 6.14×）
- **含义**：服务端每秒向所有在线观众成功投递的总弹幕条数（实时直播系统最核心的吞吐指标）。
- **为什么飙升 6.14×？**
  - 每次 `WriteMessage` 都有固定开销：写超时设置 `SetWriteDeadline` + WebSocket 帧头封装 + 内核 `send/WSASend` 系统调用 + TCP 协议栈打包。
  - 批处理将 64 条弹幕合并为 1 帧后，这整套固定开销被 **64 条消息均摊**，单机吞吐直接突破 **195.6 万 msg/s**。

#### (5) `WS Frames Recv` & `msgs/frame` — 下行帧总数与帧压缩比（`1,647,831 → 153,200` 帧，⬇️ 90.7%；`1.00 → 63.96` 条/帧，⬆️ 64×）
- **含义**：实际在网络上传输的 WebSocket 文本帧数量，以及平均每帧打包了多少条弹幕。
- **为什么是 `63.96` 而不是刚好 `64.00`？**
  - 高频风暴下，每房上行约 `3,260 msg/s`，只需约 **`19.6 ms`** 就能攒满 `maxBatchSize = 64` 条，立刻触发「满批提前刷出」，根本不等 100ms 定时器；仅压测末尾收尾的最后几批不足 64 条，由 100ms 定时器兜底刷出，所以均值极度接近上限 `64`（`63.96`）。

#### (6) `Latency` — 端到端延迟 Avg / P50 / P95 / P99 / Max（重载 ⬇️ 56×，轻载 ⬆️ 符合预期）
- **含义**：从发言客户端打上 `sent_at` 时间戳发出，到房间内任意观众客户端收到并解析出该弹幕的毫秒差（`nowMs - msg.SentAt`）。
  - **P50**：一半用户的体验延迟（中位数）；
  - **P95 / P99**：最慢 5% / 1% 请求的长尾延迟（大厂 SLA 核心考核指标，专门抓抖动与积压）。
- **为什么重载风暴下 P99 从 `4,105 ms` 暴降到 `73 ms`（降 98.2%）？**
  - 优化前系统已过载（消费速度 < 生产速度），消息在 `client.send` 和 TCP 内核发送队列里严重排长队，队尾延迟线性雪崩到 4~5 秒。
  - 优化后系统消费能力翻 6 倍以上，排队延迟趋近于 0；并且由于高频下约 20ms 就攒满 64 条提前刷出，所以实测 **Avg 仅 `28.7 ms`、P99 仅 `73 ms`**（甚至小于 100ms 窗口上限！）。
- **为什么中轻载（`interval=15ms`）下延迟反而从 `7ms` 升到 `61.8ms`（P99 `14ms → 113ms`）？**
  - 这是批量聚合**必然且可控的 Trade-off**：当房间每秒只有 ~300 条弹幕、100ms 内攒不满 64 条（平均 35 条）时，必须等 100ms 定时器到期才刷出。
  - 均匀到达的消息平均等待半个窗口（`~50ms`），第 1 条到达的消息最多等满 1 个窗口（`~100ms`），加上网络和解析开销，恰好对应实测的 `P50 = 62ms`、`P99 = 113ms`。
  - **工程价值**：人眼对直播弹幕 `100ms` 以内的延迟完全无感知，用轻载下可忽略的 `+50ms`，换取高峰弹幕风暴下 **P99 从 4 秒卡死降到 73ms** 的质变，性价比极高。

#### (7) `Server Alloc` & `Mallocs` — 服务端堆分配总量 vs 单位分配成本
- **含义**：压测期间服务端通过 Go 堆分配器累计申请的字节数（`runtime.MemStats.TotalAlloc`）和申请次数（`Mallocs`）。
- **为什么绝对值从 `+20.58 MB` 升到 `+70.35 MB`，而单位成本却从 `12.49 MB/百万条` 降到 `7.18 MB/百万条`（⬇️ 42.5%）？**
  - 绝对值上升是因为优化后 5 秒内真实处理了 **5.95 倍**的弹幕量（`980 万条` vs `164 万条`），上行解析（`ReadMessage` + `json.Unmarshal/Marshal`）本身随上行条数增加而增加。
  - 将总分配除以送达弹幕总数（归一化到每百万条弹幕）后，堆内存消耗**直降 42.5%**——这正是 `sync.Pool` 引用计数帧（[pool.go](file:///e:/project/live-house/internal/ws/pool.go)）把原本每次 12KB 的批量拼帧分配归零后的直接收益。

#### (8) `Server GC` — GC 周期数与 STW 停顿时间
- **含义**：压测期间触发的垃圾回收次数（`NumGC`）以及 Stop-The-World 累计停顿毫秒数（`PauseTotalNs`）。
- **为什么单百万条弹幕的 GC 停顿下降 63.3%（`1.50 ms → 0.55 ms`）？**
  - Go 并发三色标记 GC 的 STW 极短（本机平均每次仅 `0.1~0.6 ms`），批量聚合 + `sync.Pool` 减少了大量短命临时对象的产生，显著拉长了单位吞吐对应的 GC 周期。

#### (9) `Server Rooms` & `Server Goroutines` — 资源回收与零泄漏指标
- **含义**：压测前、峰值、全部断开后的活跃房间数与协程总数。
- **精确核算峰值协程数 `1,209`**：
  $$6\text{（HTTP/信号/基础协程）} + 600 \times 2\text{（每连接 ReadPump + WritePump）} + 3\text{（3 个 Room.Run）} = 1,209$$
- **为什么断开后能严丝合缝回到 `6`？**
  - 断线时 `ReadPump` 退出 → `Room.Unregister` 唯一关闭 `client.send` → `WritePump` 读到 `!ok` 优雅退出并关闭底层连接；
  - 房内最后 1 人离房 → `Room.Run` 先 `close(r.done)`、`defer timer.Stop()` 停止定时器、回调 `Hub.removeRoom` 指针比对删房后退出协程，确保 **0 协程泄漏、0 定时器泄漏、0 房间泄漏**。

---

## 三、全栈极限探顶：14,000 长连接、220 万 QPS、真 Redis/Kafka 与 100 万条 MySQL 落盘

### 1. 单机长连接规模阶梯探顶（2,000 → 10,000 → 14,000 并发长连接零泄漏）

| 指标 | 2,000 并发（20 房） | 10,000 并发（100 房） | **14,000 并发（140 房 · Windows 端口探顶）** |
| :--- | :---: | :---: | :---: |
| **建连成功率 / 耗时 (`Dial`)** | `2,000/2,000`（`262ms`） | `10,000/10,000`（`2.047s`） | **`14,000/14,000`（`2.615s`，0 错，5,354 连/s）** |
| **送达总数 / 送达率** | `320,000`（`100.00%`） | `500,000`（`100.00%`） | **`555,600`（`100.00%`，0 错帧）** |
| **下行吞吐 (`Delivery QPS`)** | `78,991 msg/s` | `98,032 msg/s` | **`135,490 msg/s`** |
| **端到端延迟 (`Avg / P50 / P99`)** | `60.7 / 56 / 121 ms` | `103.7 / 112 / 221 ms` | `117.0 / 120 / 247 ms` |
| **峰值堆内存 (`Peak Heap`)** | `36.81 MB`（`18.4 KB/连`） | `169.99 MB`（`17.4 KB/连`） | **`233.26 MB`（`17.1 KB/连接`）** |
| **GC 表现** | `+5` 次（`0.53 ms`） | `+7` 次（`2.55 ms`） | **`+9` 次，总 STW 仅 `2.03 ms`** |
| **房间与协程零泄漏** | `20→0` · `6→4,026→6` | `100→0` · `6→20,106→6` | **`140→0` · `6 → 28,146 → 6`（严格归零）** |

> **瓶颈定性与实战排坑**：
> 1. **为什么停在 14,000？** Windows 默认回环动态端口范围仅 `49152..65535`（共 **16,384 个**），14,000 连接已逼近单机单 IP 的操作系统端口物理上限；此时服务端堆内存仅 **233 MB（17.1 KB/连接）**、GC 停顿仅 **2ms**，说明代码本身远未见顶（在 Linux 放开端口/fd 或多网卡下，8GB 内存可线性支撑 10~20 万+ 连接）。
> 2. **Windows `SOMAXCONN = 200` 排坑**：初测 `-dial-conc=300` 瞬间打爆 Windows 默认 200 监听队列触发 `WSAECONNREFUSED`；调整 `-dial-conc=80` 并加短退避重试后，**14,000 连接 2.615 秒内 0 错误全部连上**。

### 2. 纯 WS 引擎持续高压极限（2,218 万条 · 220.4 万 QPS）

**场景 D**：`4 房间 × 300 观众 = 1,200 并发长连接`，每房 10 个发言人每 `2ms` 持续发压 **10 秒**（含 AC 自动机敏感词过滤 + 100ms/64 条批量聚合 + `sync.Pool`）：

| 指标 | 实测结果 | 为什么能达到这个量级？ |
| :--- | :---: | :--- |
| **建连 (`Dial`)** | `1,200/1,200 ok`（`186ms`，0 错） | — |
| **上行发送 (`Upstream Sent`)** | `73,954` 条（`7,347 msg/s`，0 错） | 每房每秒处理 ~1,837 条完整上行弹幕（含 AC 脱敏 + UUID v7 + JSON 编解码） |
| **扇出总送达 (`Fan-out Received`)** | **`22,186,200` 条（2,218.6 万条）** | **100.00% 送达**，0 丢包、0 解码错误 |
| **稳态广播吞吐 (`Delivery QPS`)** | **`2,204,241 msg/s`（220.4 万 QPS）** | 批量聚合 + `sync.Pool` 复用把 2,218 万条广播压缩为仅 `347,100` 次 WS 写帧（**63.92 条/帧**），单机原生 Windows 突破 **220 万 QPS** |
| **端到端延迟 (`Avg / P50 / P95 / P99`)** | `77.6 / 62 / 193 / 281 ms` | 持续 10 秒 220 万 QPS 极限高压下仍保持百毫秒级响应，无雪崩 |
| **服务端堆分配（归一化）** | `+119.02 MB`（**`5.36 MB / 百万条`**） | 折算**每送达 1 条广播弹幕服务端仅分配 `5.6 字节`** 堆内存！ |
| **GC 表现** | `+8` 次，总停顿 `12.38 ms` | 10 秒 2,218 万条吞吐中 GC 停顿占比仅 **0.12%** |
| **房间与协程零泄漏** | 房 `4 → 0`；协程 **`6 → 2,410 → 6`** | $6 + 1200\times 2 + 4 = 2410$，压测结束后严格归零 |

### 3. 真实全链路极限（WS + AC + 真 Docker Redis 7 + 真 Docker Kafka 3.9 + 双节点跨服）

接入真实运行的 Docker `redis:7-alpine`（热缓存 Pipeline + Pub/Sub）与 `apache/kafka:3.9.0`（KRaft 3 分区），拓扑均为 `4 房 × 300 人 = 1,200 长连接`：

| 测试场景 | 上行速率 | 下行分发吞吐 (`Delivery QPS`) | 送达率 | 端到端 P50 / P99 | 回收与零泄漏 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **单节点全链路稳态上限**（真 Redis + 真 Kafka，`interval=12ms`） | `3,285 msg/s` | **`985,619 msg/s`（98.6 万/s）** | **`100.00%`**（592.6 万条） | **`64 / 127 ms`** | 房 `4→0` · 协程 `9→2424→8` |
| **单节点全链路过载峰值**（真 Redis + 真 Kafka，`interval=2ms`） | **`13,246 msg/s`** | **`1,402,218 msg/s`（140.2 万/s）** | `35.29%`（背压保护触发） | `654 / 1,224 ms` | 房 `4→0` · 协程 `9→2426→8` |
| **双节点跨服 Pub/Sub**（`:18095 ↔ :18096` + 真 Redis，`interval=2ms`） | `11,147 msg/s` | **`1,068,846 msg/s`（106.9 万/s）** | `31.96%`（背压保护触发） | `792 / 1,855 ms` | 房 `4→0` · 协程 `6→1222→6` |

> **为什么真全链路在 ~3,500–4,600 上行/s（~100–140 万下行/s）触顶？**
> - 单节点 Docker Redis 7 是单线程模型，且每条上行弹幕在 `Client.handleMessage` 中同时触发 1 次 `HistorySaver.Save`（Redis List Pipeline）和 1 次 `MessageBus.Publish`（Redis Pub/Sub）；超过 ~4,600 上行/s 后，单线程 Redis 与 `go-redis` Pub/Sub 订阅端默认通道缓冲（`Channel()` 默认 100）达到饱和并自动丢弃溢出的实时推送帧，系统触发背压自保、进程与连接 0 崩溃、断连后订阅与协程 100% 清理。
> - **线上扩容方向**：Redis Pub/Sub 可按 `room_id` 一致性哈希分片到多台 Redis 实例，同时将 `go-redis` 的 `WithChannelSize` 调大并将热缓存写入改为异步微批，即可把全链路零丢包稳态线性推高数倍。

### 4. 100 万条真实 Kafka 3.9 → Consumer → MySQL 8.4 幂等落盘极限

使用 `cmd/bench -mode=kafka` 直接调用生产代码 `mq.NewProducer`（`franz-go`、`AllISRAcks`、20ms Linger）+ 3 个并发 `mq.NewConsumer` 实例（对应 3 分区，`batch=500`，禁用自动提交）+ `repo.DanmakuRepo.BatchInsertIgnore`（MySQL 8.4 `INSERT IGNORE` + `uk_msg_id` 唯一索引去重）：

| 阶段 | 处理量 | 耗时 | 实测极限吞吐 | 一致性校验 |
| :--- | :---: | :---: | :---: | :---: |
| **Stage 1：Kafka 3.9 异步生产（16 协程）** | **1,000,000 条** | **`1.36 s`** | **`735,048 msg/s`（73.5 万/s）** | `err = 0`（AllISRAcks 全部落盘 Broker） |
| **Stage 2：3 并发 Consumer → MySQL 8.4 批量幂等落盘** | **1,000,000 条** | **`18.467 s`** | **`54,151 rows/s`（5.41 万行/s）** | **`1,000,000 / 1,000,000`（`loss=0, dup=0`）** |
| **端到端全链路总计（生成 → Kafka → MySQL）** | **1,000,000 条** | **`19.827 s`** | **~5.04 万条/s 全链路归档** | 100% 精确一次落库（自动清理压测行） |

> **为什么 Kafka 生产（73.5 万/s）比 MySQL 落盘（5.41 万行/s）快 13.6 倍，这恰恰证明了架构的价值？**
> - 直播间突发流量（如中奖/进球瞬间）上行可冲到数万条/s，**Kafka 73.5 万/s 的写入吞吐像巨型蓄水池一样瞬间吃下全部洪峰**，实时弹幕毫秒级飘屏零卡顿；
> - 后端 `cmd/consumer` 按 MySQL 最舒适的 **5.41 万行/s 批量匀速落盘**，就算瞬间积压 **100 万条弹幕，也能在 18.5 秒内全部零丢失、零重复追平入库**！

---

## 四、核心算法与内存池微基准测试（`go test -bench -benchmem`）

### 指标通用含义
- **`ns/op`**：单次操作平均耗时（纳秒），越小越快；
- **`B/op`**：单次操作在堆上新分配的字节数，越小对 GC 越友好；
- **`allocs/op`**：单次操作触发的堆分配次数，`0 allocs/op` 代表彻底零堆分配（热路径黄金标准）。

### 1. AC 自动机敏感词过滤（1,000 词库，[sensitive_test.go](file:///e:/project/live-house/internal/guard/sensitive_test.go)）

| 基准测试项 | `ns/op` | `B/op` | `allocs/op` | 为什么有这个差异？ |
| :--- | :---: | :---: | :---: | :--- |
| `BenchmarkNaiveLoop1000Words_Clean` | `25,987` | `0` | `0` | 朴素方案拿 1,000 个词逐个扫描弹幕，复杂度 $O(N \times K)$，词库翻 10 倍耗时就翻 10 倍 |
| `BenchmarkSensitiveFilter1000Words_Clean` | **`530.3`** | **`0`** | **`0`** | **为什么快 ~49×？** AC 自动机只把弹幕从头到尾走一遍，摊还复杂度 $O(N)$，与词库大小 $K$ 无关。<br>**为什么 0 alloc？** 快路径直接用 `for _, r := range text` 边解码 UTF-8 边走状态机，无命中直接原样返回 `string`，完全不分配 `[]rune` |
| `BenchmarkSensitiveFilter1000Words_Hit` | **`1,009`** | **`64`** | **`1`** | 确认命中后才进慢路径，转 `[]rune` 后直接**原地覆写 `'*'`**（不额外拷贝第二份切片），再转回 `string`（仅 1 次最终字符串分配） |

### 2. `sync.Pool` 引用计数批量帧复用（64 条弹幕拼帧，[room_test.go](file:///e:/project/live-house/internal/ws/room_test.go)）

| 基准测试项 | `ns/op` | `B/op` | `allocs/op` | 为什么有这个差异？ |
| :--- | :---: | :---: | :---: | :--- |
| `BenchmarkEncodeBatch64_NoPool`（6B 基线） | `3,511` | `12,288` | `1` | 每次刷盘都 `make([]byte, 0, total)` 向堆申请 12KB 新切片，触发 `runtime.mallocgc` 与内存清零，用完即成 GC 垃圾 |
| `BenchmarkEncodeBatch64_WithPool`（6C 池化） | **`722.5`** | **`0`** | **`0`** | **为什么 `B/op` 和 `allocs/op` 归零？** 稳态下从 `batchFramePool` 直接借出已预热好的 16KB 缓冲，重置 `buf[:0]` 复用，所有 `WritePump` 写完归零后还回池中。<br>**为什么耗时也降了 4.9×？** 省掉了每次 12KB 堆内存分配和零值初始化（`memclr`）开销，只剩纯 `append` 内存拷贝！ |

---

## 五、`pprof` CPU 与 Heap 深度剖析（场景 C）

**场景 C 压测数据**：`5 房 × 100 人 = 500 连接`，每房 10 人每 `5ms` 发压 6 秒，期间自动抓取 4 秒 CPU Profile 与 Heap Profile：
- 吞吐：**`966,223 msg/s`**（580.28 万条，**100.00% 送达**），帧压缩比 **`63.77 条/帧`**，延迟 **Avg `23.2ms` / P50 `23ms` / P99 `52ms`**，协程 **`6 → 1011 → 6`**。

### `pprof` 字段含义速查
- **`flat` / `flat%`**：该函数**自身代码**直接消耗的 CPU 时间 / 内存分配及占比（不含它调用的子函数）；
- **`cum` / `cum%`**：该函数**连同其所有下游子函数**累计消耗的 CPU / 内存及占比；
- **`sum%`**：从第 1 名到当前行的 `flat%` 累加占比；
- **`alloc_space`**：进程启动以来在堆上**累计分配过**的总字节数（专门用来揪出制造 GC 压力的短命对象热点，比 `inuse_space` 更能反映高并发 GC 压力）。

### 1. CPU Profile Top 10（`go tool pprof -top -nodecount=10 tmp/cpu.pprof`）

| 排名 | 函数名 | `flat%` | `cum%` | 根因解读 |
| :---: | :--- | :---: | :---: | :--- |
| 1 | `runtime.cgocall` | `64.02%` | `64.44%` | Windows 平台上 Go 的底层网络系统调用（WinSock IOCP）经由 `cgocall` 陷入内核态 |
| 2 | `runtime.semasleep` | `6.28%` | `6.28%` | 调度器信号量休眠/唤醒等待 |
| 3 | `runtime.osyield.func1` | `3.56%` | `3.56%` | 高并发协程调度让出 CPU |
| 4 | `runtime.semawakeup` | `2.09%` | `2.09%` | 唤醒就绪协程 |
| 5 | `runtime.netpollQueueTimer` | `1.67%` | `1.67%` | `SetWriteDeadline` / `SetReadDeadline` 注册网络超时定时器 |
| 6 | `runtime.netpoll` | `1.05%` | `2.93%` | 网络多路复用轮询（Windows IOCP / Linux epoll） |
| 7 | `runtime.lock2` | `0.84%` | `9.41%` | 运行时内部锁（主要来自通道/netpoll 内部同步） |
| 8 | `internal/poll.(*FD).execIO` | `0.63%` | **`66.95%`** | 汇总项：证明 **三分之二的 CPU 都在操作系统底层网卡 I/O** |
| 9 | `runtime.memmove` | `0.63%` | `0.63%` | 字节切片拷贝 |
| 10 | `runtime.selectgo` | `0.63%` | `4.39%` | `Room.Run` / `WritePump` 的 `select` 多路复用 |

> **关键结论**：**`Room.Run()`、`SensitiveFilter.Filter()`、`acquireBatchFrame()` 均未进入 CPU Top 10！** 说明 Go 业务逻辑、AC 自动机、批量聚合与 `sync.Pool` 已几乎不占 CPU，性能瓶颈已经被彻底压到了操作系统内核网络 I/O 边界。

### 2. Heap Profile Top 10（`go tool pprof -top -alloc_space -nodecount=10 tmp/heap.pprof`）

| 排名 | 函数名 | `flat` (`flat%`) | `cum` (`cum%`) | 根因解读 |
| :---: | :--- | :---: | :---: | :--- |
| 1 | `io.ReadAll` | `15.51 MB` (`28.61%`) | `15.51 MB` (`28.61%`) | `gorilla/websocket.ReadMessage()` 内部每次读帧都会通过 `io.ReadAll` 分配新 `[]byte` |
| 2 | `bytes.Clone` | `7.50 MB` (`13.84%`) | `7.50 MB` (`13.84%`) | `encoding/json.Marshal` 生成最终 JSON 切片 |
| 3 | `reflect.unsafe_New` | `4.00 MB` (`7.38%`) | `4.00 MB` (`7.38%`) | 标准库 `encoding/json` 反射开销 |
| 4 | `bufio.NewReaderSize` | `3.51 MB` (`6.48%`) | `3.51 MB` (`6.48%`) | 500 条新连接建连时的读缓冲初始化（一次性开销） |
| 5 | `runtime.mallocgc` | `3.00 MB` (`5.54%`) | `3.00 MB` (`5.54%`) | 通用小对象分配 |
| 6 | `ws.(*Client).handleMessage` | `3.00 MB` (`5.53%`) | `17.00 MB` (`31.37%`) | 上行消息反序列化 + 覆写字段 + 序列化总计 |
| 7 | `ws.NewClient` | `1.50 MB` (`2.77%`) | `1.50 MB` (`2.77%`) | 500 条连接建连初始化 `send(256)` 通道（一次性开销） |
| 8 | `websocket.(*Conn).write` | `1.50 MB` (`2.77%`) | `2.00 MB` (`3.69%`) | 写帧底层小缓冲 |
| 9 | `pprof.StartCPUProfile` | `1.16 MB` (`2.13%`) | `1.16 MB` (`2.13%`) | 采样器自身开销 |
| 10 | `ws.init.func1` (`batchFramePool`) | **`1.02 MB` (`1.87%`)** | **`1.02 MB` (`1.87%`)** | **实证亮点**：580 万条弹幕、9.1 万次批量刷盘全程，`sync.Pool` 仅造了约 64 块 16KB 缓冲就完成了全部周转！ |

### 3. 如果未来还要继续突破极限，下一阶段优化方向（面试加分项）

根据上面 `pprof` 暴露出的**真正剩余热点**，如果单机要进一步冲击更高极限，可以按投入产出比依次做：
1. **消除上行 `io.ReadAll`（占总分配 28.6%）**：将 `c.Conn.ReadMessage()` 改为 `c.Conn.NextReader()` + 每连接复用固定 `4KB` 读缓冲，可把上行读帧分配降为 0。
2. **替换标准库 `encoding/json`（占 `cum 31.4%`）**：热路径改用 `bytedance/sonic`（SIMD 加速）或手写 `Message` 零反射 JSON 编解码，消除 `bytes.Clone` 与 `reflect.unsafe_New`。
3. **十万级静态长连接内存极致压缩**：在 Linux 上将 `gorilla/websocket`（每连接 2 协程 + 读写缓冲 ~18KB）升级为 `gobwas/ws` + `epoll` 事件驱动模型（空闲连接零常驻协程），单连接内存可压到 ~2KB。

---

## 六、功能与并发自动化验收测试总览（27 项全绿）

| 所属包 | 测试项数 | 核心验证点 |
| :--- | :---: | :--- |
| `internal/guard` | 5 | AC 自动机中文/英文大小写/Emoji/重叠词/`fail` 后缀传播、nil/空词库安全、**无命中 0 alloc 断言**、32 协程并发安全 |
| `internal/ws` | 6 | 100ms 窗口合并 JSON 数组、单条 JSON 对象零拷贝、满 64 条不等窗口立刻刷出、关闭聚合直发、`Frame` 引用计数与超大帧丢弃、**32 并发池化复用防踩脏** |
| `cmd/server` | 11 | 同房广播与跨房隔离、身份防伪造、慢客户端 400 条背压（合为 7 帧）、50 并发零泄漏（`3→3`）、心跳超时踢人、热缓存与 `/api/history`、Lua 限流仅提醒发送者、跨节点 Pub/Sub 与退订零泄漏、UUID v7 投递 Kafka、Redis 未命中回源 MySQL、敏感词全链路一致脱敏、15 条突发合为 1 帧 |
| `internal/mq` | 4 | 满批刷盘与重复 `msg_id` 幂等跳过、超时刷盘与毒丸跳过、MySQL 宕机扣住 Offset 指数退避重试、优雅停机刷完缓冲 |
| `internal/repo` | 1 | `ws.Message` ↔ `repo.DanmakuRecord` 毫秒时间戳与默认色无损转换 |
