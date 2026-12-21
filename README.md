# lingmu（灵幕）

> 基于 Go 的**高并发实时直播弹幕与智能风控后端系统** —— 聚焦长连接并发模型、慢客户端背压隔离、抗广播风暴、中间件削峰落盘、`pprof` 性能调优，以及**快慢双层风控（AC 自动机 + 异步纯 Go ReAct 房管 Agent）**。

<p align="left">
  <img src="https://img.shields.io/badge/Go-1.27-00ADD8?style=flat&logo=go" alt="Go" />
  <img src="https://img.shields.io/badge/Framework-Gin-008ECF?style=flat" alt="Gin" />
  <img src="https://img.shields.io/badge/Protocol-WebSocket-4A154B?style=flat" alt="WebSocket" />
  <img src="https://img.shields.io/badge/Cache%20%26%20PubSub-Redis-DC382D?style=flat&logo=redis&logoColor=white" alt="Redis" />
  <img src="https://img.shields.io/badge/MQ-Kafka-231F20?style=flat&logo=apachekafka&logoColor=white" alt="Kafka" />
  <img src="https://img.shields.io/badge/Storage-MySQL-4479A1?style=flat&logo=mysql&logoColor=white" alt="MySQL" />
  <img src="https://img.shields.io/badge/AI%20Agent-ReAct%20%2F%20ToolCalling-4F46E5?style=flat" alt="AI Agent" />
</p>

---

## 项目定位

真实大流量直播间弹幕系统的核心难点不在 CRUD，而在于五个高并发与智能风控工程问题：

1. **多房间并发隔离**：如何避免单一大锁拖垮全服，并在空房间时安全回收 Goroutine 与内存？
2. **慢客户端背压隔离**：单房间混入弱网/卡死客户端时，如何保证绝不阻塞同房间其他正常观众？
3. **抗广播风暴与 GC 抖动**：热点大房间高频弹幕下，如何降低系统调用频次、堆内存分配与 P99 延迟？
4. **跨节点扩展与削峰落盘**：如何支撑多实例水平扩容，并在数据库抖动时不阻塞实时广播且保证落库幂等？
5. **快慢双层智能风控**：如何在零侵入热链路吞吐的前提下，结合同步 AC 自动机与异步大模型 Agent 拦截谐音辱骂、拆字引流，同时防止弹幕风暴烧穿 Token、防误封与防自激死循环？

---

## 界面展示

> **B站 × Apple 极简白昼风格直播弹幕室**（纯单文件零构建依赖，[web/index.html](./web/index.html) 开箱即用）

![灵幕 LingMu 直播弹幕室界面展示](./docs/ui_preview.svg)

- **大厂直播间沉浸体验**：分段式多房间快速切换、防重叠多轨道弹幕飘屏（支持开关 / 透明度 / 字号调节）、自己弹幕高亮边框、「🤖 AI 房管」专属靛蓝徽章与全房警示飘屏、限流/禁言顶部磨砂提示。
- **全链路能力联动**：进房自动调 `GET /api/history` 加载历史弹幕并展示 Redis/MySQL 分割线；实时计算端到端 RTT 延迟与吞吐速率；支持一键「⚡ 连发 10 条（测 Lua 限流）」、**顶栏「🤖 AI 房管」弹窗零重启热配置大模型与测试连通**、切换「🛠️ 帧日志」与直达 `pprof`。

---

## 系统架构

### 1. 宏观 5 层架构全貌（L1 ~ L5 + 高并发调优全栈封版）

![lingmu 宏观分层架构图](./docs/macro_architecture.svg)

> 🖱️ **宏观交互版**：[在线预览 `macro_architecture.html`](https://htmlpreview.github.io/?https://github.com/afspero/lingmu/blob/main/macro_architecture.html) · [查看源码](./macro_architecture.html)

### 2. 微观流程架构（Day 1 ~ Day 14：WS 引擎 + AC 敏感词 + 批量/Pool + Redis + Kafka/MySQL + 压测）

![lingmu 微观流程架构图](./docs/architecture_diagram.svg)

> 🖱️ **微观交互版（支持点击按钮高亮 6 条核心链路 & 点击模块查看源码职责）**：
> [在线预览 `architecture_diagram.html`](https://htmlpreview.github.io/?https://github.com/afspero/lingmu/blob/main/architecture_diagram.html) · [查看源码](./architecture_diagram.html)（克隆仓库后直接用浏览器双击打开体验最佳）
>
> 🎬 **算法教学动画**：[AC 自动机三阶段交互动画 (`ac_automaton_animation.html`)](./ac_automaton_animation.html)（离线双击打开，可视化 Trie 构建、BFS `fail` 指针与 `maxLen` 后缀传播、$O(N)$ 扫描打码）
>
> 🔥 **真实 `pprof` 火焰图报告**：[在线预览 `flamegraph_report.html`](https://htmlpreview.github.io/?https://github.com/afspero/lingmu/blob/main/flamegraph_report.html) · [查看源码](./flamegraph_report.html)

### 3. 异步语义风控房管 Agent 架构（Day 15 ~ Day 18：8A ~ 8D 快慢双层闭环）

![lingmu 异步语义风控房管 Agent 工作流架构图](./docs/agent_architecture.svg)

> 🤖 **Agent 交互版（支持点击按钮高亮 5 条风控闭环链路 & 点击任意模块查看源码职责）**：
> [在线预览 `agent_architecture.html`](https://htmlpreview.github.io/?https://github.com/afspero/lingmu/blob/main/agent_architecture.html) · [查看源码](./agent_architecture.html)

<details>
<summary>展开查看完整全栈架构（含热路径广播 + 削峰落盘 + 异步 AI 房管 Agent 闭环）</summary>

```mermaid
flowchart LR
    Client["观众客户端 (WebSocket)"] --> Gateway["接入层 (/ws & /api/history)"]
    Gateway --> NodeA["Go 弹幕节点 A (Gin + Hub/Room)"]
    Gateway --> NodeB["Go 弹幕节点 B (Gin + Hub/Room)"]

    NodeA --> Guard["同步风控: Redis O(1)禁言 + Lua 限流 + AC 自动机"]
    Guard --> Room["Per-Room 事件循环 (背压隔离 + 100ms 批量聚合)"]

    NodeA -- "跨节点 Publish" --> RedisPubSub["Redis Pub/Sub"]
    RedisPubSub -- "实时 Subscribe" --> NodeB
    NodeA -- "最近 100 条热弹幕" --> RedisList["Redis List"]

    NodeA -- "异步削峰写入" --> Kafka["Kafka (danmaku_events)"]
    Kafka -- "消费组: danmaku-mysql-writer" --> Consumer["cmd/consumer (批量幂等落盘)"]
    Consumer --> MySQL["MySQL (danmaku_messages & agent_audit_logs)"]

    Kafka -- "消费组: danmaku-agent-moderator" --> Agent["cmd/agent (按房折叠压缩 + 有界背压 + ReAct)"]
    Agent -- "查历史 / 写审计" --> MySQL
    Agent -- "写 TTL 禁言 / 候审词" --> RedisGuard["Redis (mute / cd / candidates)"]
    Agent -- "发 AI 房管警示 (MsgType=ai)" --> RedisPubSub
    RedisGuard -. "O(1) Fail-Open 热拦截" .-> Guard
```

</details>

---

## 核心工程设计

### 全部已实现并量化验证（Day 1 ~ Day 18 全栈封版）
- **Hub + Per-Room 无锁事件循环**：每个活跃直播间独立运行 `Room.Run()` 协程管理房内 `clients` 集合，消除跨房间锁竞争；`Hub` 采用 `sync.RWMutex` Double-Check 懒创建房间。
- **独占读写双协程（`ReadPump` / `WritePump`）**：严格遵守 `gorilla/websocket` 单读单写并发约束，所有下行帧、Ping 心跳、Close 帧统一收口至 `WritePump` 串行发送。
- **慢客户端非阻塞背压**：每个客户端配独立带缓冲写队列（`256` 帧），广播时通过 `select + default` 非阻塞投递，队列满则原子计数并丢弃溢出普通弹幕，绝不阻塞 `Room.Run()`。
- **心跳保活与零 Goroutine 泄漏**：`SetReadLimit`（4KB）防大包攻击，`SetReadDeadline` + `SetPongHandler` 自动续期与超时踢出僵死连接；写通道关闭权唯一收口在 `Room.Run()`，配合 `done` 通道与 `Hub.Join` 重试实现无竞态空房间自动回收。
- **Redis 热弹幕缓存 + `/api/history` + Cache-Aside 回源（4A / 5D）**：使用 `Pipeline` 将 `LPUSH` + `LTRIM 0 99` + `EXPIRE` 合并为 1 次网络 RTT 写入 `danmaku:recent:{room_id}`；`/api/history` 通过 `FallbackHistoryReader` 优先查 Redis，未命中时自动回源 MySQL 并回填 Redis，最后以 `json.RawMessage` 零重编响应。
- **双重风控：Redis Lua 限流（4B）+ AC 自动机敏感词过滤（6A）**：
  - 基于 Redis `ZSet` + 原子 Lua 脚本（`EVALSHA` 缓存 + `atomic.Uint64` 防同毫秒覆盖）实现单用户每 3 秒最多 5 条发言限制，超频单播提示，Redis 异常自动 Fail-Open；
  - 自研基于 **Trie + BFS `fail` 指针 + `maxLen` 后缀传播** 的 Aho-Corasick 自动机（`internal/guard/sensitive.go`），按小写 `rune` 匹配并原地打码为 `*`；构建后只读无锁并发安全，无命中弹幕走快路径直接扫描 `string` 实现 **0 堆分配（`0 allocs/op`）**，在序列化/缓存/Kafka/广播前统一脱敏保证全链路一致。
- **抗广播风暴：100ms 批量聚合广播（6B）+ `sync.Pool` 引用计数帧复用（6C）**：
  - `Room.Run()` 引入**懒启动单次定时器**（静默房间 `timerC == nil` 零空转 CPU），攒满 **64 条**或等满 **100ms** 触发刷出；单条直发 `{...}` 零拷贝，多条拼装为 JSON 数组帧 `[{...},{...}]`（前端原生兼容），支持 `-batch-window 0` 一键关闭做压测对照；
  - 批量帧通过 `internal/ws/pool.go` 的 `*Frame` 原子引用计数（`Retain` / `Release`）结合 `sync.Pool` 复用底层 16KB 缓冲：分发前 `+1`、背压丢弃或分发结束 `-1`、`WritePump` 写完网卡 `-1`，最后一个归零的协程将其安全归还池中（> 64KB 超大帧直接丢弃给 GC 防内存滞留），稳态下批量拼帧 **0 堆分配**且零并发踩脏风险。
- **Redis Pub/Sub 跨节点实时互通（4C）**：每房间按需订阅 `danmaku:pubsub:room:{room_id}`（先 `Receive` 确认订阅防首条漏包，空房退出时 `defer cancelSub()` 自动退订防泄漏）；发布失败自动降级本地广播，支持 `:8080` / `:8081` 多节点水平扩展。
- **Kafka 异步削峰 + 独立 Consumer 批量幂等落盘 MySQL（5A ~ 5D）**：
  - 服务端统一生成时间有序 **UUID v7 `msg_id`**（防伪造）并由 `franz-go` 异步 `Produce`（`20ms` Linger 微批 + `AllISRAcks` + `Key=room_id` 保同房间分区有序），停机时监听信号优雅 `Flush`；
  - 独立进程 `cmd/consumer` 禁用自动提交 Offset，以动态超时 `PollRecords` 单协程实现「满 100 条或满 500ms」双触发，调用 GORM 批量 `INSERT IGNORE`（`uk_msg_id` 唯一索引幂等去重），落库成功后再手动 `CommitUncommittedOffsets`；MySQL 宕机时扣住 Offset 指数退避重试，恢复后不丢不重。
- **自研多房间压测与 `pprof` 调优（积木 7）**：`cmd/bench` 支持独立被测节点与并发压测端，自动汇总送达率、分发 QPS、帧压缩比、P50/P95/P99 延迟、服务端内存/GC/协程泄漏与 CPU/Heap `pprof` 采集。
- **异步语义风控房管 Agent（积木 8A~8D，详见 [AGENT_PLAN.md](./AGENT_PLAN.md)）**：
  - **热冷隔离**：主链路仅增加 O(1) Redis 禁言查询（Fail-Open）与 `MsgType` 防伪造覆写；独立进程 `cmd/agent` 以消费组 `danmaku-agent-moderator` 异步消费 Kafka，入口过滤 AI/系统消息防自激死循环；
  - **抗弹幕风暴**：Per-Room 微批聚合（50 条/15s）+ 复读折叠与高风险样本优先保留 + 零成本水弹幕规则预筛（10,000 条实测样本压降 **97.20%**）+ 有界 WorkerPool 非阻塞背压丢弃；
  - **纯 Go ReAct 闭环**：基于标准库 `net/http` 对接 OpenAI 兼容协议（DeepSeek / 通义 / Gemini / Ollama），提供 5 个安全受限工具（查热上下文、查 MySQL 历史、写 60~600s 临时禁言、带冷却发 AI 全房警示、敏感词仅入人工候审池），配 `MaxSteps=3` 熔断与 `agent_audit_logs` 全链路审计。

---

## 性能压测与 `pprof` 量化对比报告

> 测试环境：Windows 11 / Intel Core i7-10870H (16 逻辑核) / Go `1.27.3` / 真实本地回环 TCP WebSocket 连接（`cmd/bench` 独立服务端与发压端双进程）

### 1. 热点大房间广播风暴对比（优化前 vs 优化后）

压测拓扑：**3 房间 × 200 观众 = 600 并发长连接**，每房 10 个发言人每 `2ms` 持续发压 5 秒（含 AC 敏感词过滤）：

| 指标 | 优化前（`-batch-window=0` 逐条直发） | 优化后（`100ms/64条` 批量 + `sync.Pool`） | 提升效果 |
| :--- | :---: | :---: | :---: |
| **广播分发吞吐（Delivery QPS）** | 318,663 msg/s（31.8 万/s） | **1,956,310 msg/s（195.6 万/s）** | **6.14× 吞吐提升** |
| **总送达弹幕数 / 送达率** | 1,647,831 条（85.58%，触发背压丢包） | **9,799,000 条（100.00% 零丢失）** | **从丢包到 100% 送达** |
| **WS 下行帧数（平均条/帧）** | 1,647,831 帧（1.00 条/帧） | **153,200 帧（63.96 条/帧）** | **系统调用骤降 90.7%** |
| **端到端延迟 Avg / P50 / P95** | 1,256.7 / 979 / 3,323 ms | **28.7 / 26 / 58 ms** | **平均延迟降 97.7%** |
| **端到端 P99 延迟** | 4,105 ms | **73 ms** | **下降 98.2%（56×）** |
| **每百万条弹幕服务端堆分配** | 12.49 MB / 百万条 | **7.18 MB / 百万条** | **单位内存降 42.5%** |
| **压测后房间 & Goroutine 回收** | `3 → 0` 房 · `6 → 1209 → 6` 协程 | **`3 → 0` 房 · `6 → 1209 → 6` 协程** | **零泄漏** |

### 2. 全栈极限压测成绩单（14,000 长连接 · 220 万 QPS · 100 万条 Kafka→MySQL 落盘）

| 压测维度 | 实测极限成绩 | 关键保障与零泄漏验证 |
| :--- | :--- | :--- |
| **单机长连接上限（Windows 端口探顶）** | **`14,000` 并发长连接**（140 房 × 100 人，`2.615s` 0 错误建连） | 峰值堆仅 **`233.26 MB`（`17.1 KB/连接`）**，9 次 GC 总停顿 `2.03 ms`，断连后 Goroutine **`6 → 28,146 → 6`** 零泄漏 |
| **纯 WS 引擎持续高压极限（10s）** | **`2,204,241 msg/s`（220.4 万 QPS）** · 累计送达 **`2,218.6 万条`** | **100.00% 零丢失**，WS 帧压缩 `63.92 条/帧`，每百万条堆分配仅 **`5.36 MB`（5.6 B/条）**，协程 `6 → 2,410 → 6` |
| **真全链路零丢包稳态（真 Redis 7 + Kafka 3.9）** | **`985,619 msg/s`（98.6 万 QPS）** · 峰值 **`140.2 万 QPS`** | 592.6 万条 **100.00% 送达**，**P99 = `127 ms`**；双节点跨服 Pub/Sub 达 **`106.9 万 QPS`** 且零订阅泄漏 |
| **Kafka 3.9 异步生产极限（100 万条）** | **`735,048 msg/s`（73.5 万/s）** · 100 万条 **`1.36 秒`**写完 | `franz-go` + `AllISRAcks` + 20ms Linger，0 错误 |
| **Consumer → MySQL 8.4 幂等落盘极限（100 万条）** | **`54,151 rows/s`（5.41 万行/s）** · 100 万条 **`18.47 秒`**落完 | 3 并发 Consumer 批量 `INSERT IGNORE`（`uk_msg_id` 去重 + 手动 Offset），**`1,000,000/1,000,000` 零丢零重** |
| **异步 AI 房管弹幕风暴压缩（10,000 条实测）** | 原始 `10,000` 条 → 送审仅 **`40` 批 / `280` 条**（样本压降 **`97.20%`**） | `160` 批纯水规则跳过（0 LLM）；慢 Worker 连灌 `1,000` 批 `<50ms` 非阻塞背压丢弃，退出零 Goroutine 泄漏 |

> 📘 **完整指标拆解（每个指标含义、为何上升/下降、各层瓶颈定性、`pprof` 深度分析与下一步调优方向）**：见 [docs/BENCHMARK_REPORT.md](./docs/BENCHMARK_REPORT.md)

### 3. 核心算法与 `sync.Pool` 微基准测试（`go test -bench`）

| 基准测试项 | 耗时 | 堆内存分配 | 结论 |
| :--- | :---: | :---: | :--- |
| `BenchmarkSensitiveFilter1000Words_Clean`（AC 自动机） | **530.3 ns/op** | **0 B/op, 0 allocs/op** | 无命中零分配，领先朴素扫描 **~49×** |
| `BenchmarkSensitiveFilter1000Words_Hit`（AC 自动机命中） | **1,009 ns/op** | **64 B/op, 1 allocs/op** | 原地按 `rune` 打码 |
| `BenchmarkNaiveLoop1000Words_Clean`（朴素逐词遍历） | 25,987 ns/op | 0 B/op, 0 allocs/op | 耗时随词库规模线性恶化 |
| `BenchmarkEncodeBatch64_NoPool`（64 条批拼帧无池化） | 3,511 ns/op | 12,288 B/op, 1 allocs/op | 每刷 1 批新分配 12 KB |
| `BenchmarkEncodeBatch64_WithPool`（`sync.Pool` 引用计数） | **722.5 ns/op** | **0 B/op, 0 allocs/op** | **提速 ~4.9×，堆分配清零** |

### 4. `pprof` 火焰图与热点分析（500 并发 · 96.6 万 msg/s · P99 = 52ms）

- **CPU 热点（`go tool pprof -top tmp/cpu.pprof`）**：**66.95%** CPU 耗时完全落在操作系统内核网络 I/O（`internal/poll.(*FD).execIO` / `runtime.cgocall`），`Room.Run`、`SensitiveFilter`、`acquireBatchFrame` 均未进入 Top 10，证明 Go 业务层已无锁竞争与计算瓶颈。
- **Heap 分配（`go tool pprof -top -alloc_space tmp/heap.pprof`）**：580 万条弹幕分发全程中，`batchFramePool` 仅分配 **`1.02 MB`（占总分配 `1.87%`）**，验证了池化帧在 91,000 次批量刷盘中的高复用率；其余分配主要来自 `gorilla/websocket` 读帧（`io.ReadAll` 28.6%）与 JSON 编解码（`handleMessage` 31.4% cum）。

---

## 快速开始

### 前置依赖
- Go `1.22+`（本机验证版本：`Go 1.27.3`）
- Docker Desktop（一键拉起 Redis 7 + MySQL 8.4 + Kafka 3.9）
- 可选热重载工具：`air`（`go install github.com/air-verse/air@latest`）
- 可选 AI 房管联调：任意 OpenAI 兼容 API Key（DeepSeek / 通义千问 / Gemini）或本地 Ollama

### 启动服务

```bash
# 1. 一键拉起 Redis 7 + MySQL 8.4 (:3307) + Kafka 3.9 KRaft (:9092)
docker compose up -d

# 2. 终端 1：启动 WebSocket 接入节点（默认 :8080，默认开启 Redis 禁言/限流/AC 过滤）
go run ./cmd/server

# 3. 终端 2：启动独立 Kafka 批量落盘消费端
go run ./cmd/consumer

# 4. 终端 3（可选）：启动独立异步 AI 房管 Agent（支持 DeepSeek / 通义 / Gemini / Ollama）
# Windows PowerShell:
#   $env:AGENT_LLM_API_KEY="sk-xxx"; go run ./cmd/agent -llm-base-url https://api.deepseek.com/v1 -llm-model deepseek-chat
AGENT_LLM_API_KEY=sk-xxx go run ./cmd/agent -llm-base-url https://api.deepseek.com/v1 -llm-model deepseek-chat

# 5. 可选：再起一个 :8081 节点验证多实例跨端口实时互通与并发生产
go run ./cmd/server -addr :8081

# 6. 独立运行高并发压测（终端 A 启被测节点，终端 B 发压，自动输出 QPS/P99/GC/泄漏指标）
go run ./cmd/bench -mode=server -addr=127.0.0.1:18080 -batch-window=100ms -batch-size=64
go run ./cmd/bench -mode=client -url=ws://127.0.0.1:18080/ws -stats-url=http://127.0.0.1:18080/debug/stats -rooms=3 -clients=200 -senders=10 -interval=2ms -duration=5s
```

启动后访问：
- **弹幕调试台**：`http://localhost:8080`（点「⚡ 连发 10 条」可直接体验 Lua 限流；支持展示「🤖 AI 房管」警示徽章）
- **热弹幕历史接口**：`http://localhost:8080/api/history?room_id=1001&limit=20`
- **主节点 Goroutine 实时观测**：`http://localhost:8080/debug/pprof/goroutine?debug=1`
- **Agent 运行指标观测**：`http://localhost:8090/debug/stats`（压缩比、跳过/丢弃数、Token 消耗与活跃房间数）
- **手动体验 O(1) 临时禁言拦截**（无需配置 LLM Key）：`docker exec -it live-house-redis redis-cli SET danmaku:mute:1001:101 "测试禁言" EX 60`

---

## WebSocket 通信协议

**连接地址**：

```text
ws://localhost:8080/ws?room_id=1001&user_id=101
```

**客户端上行 JSON**：

```json
{
  "content": "666 前排围观",
  "color": "#ffffff",
  "sent_at": 1765692000000
}
```

**服务端校验并广播 JSON**（强制覆盖权威 `msg_id`、`room_id`、`user_id`、`msg_type` 防伪造，并打服务端时间戳 `created_at`）：

```json
{
  "msg_id": "019b2a10-7c4e-7b21-8f0a-9c8d7e6f5a4b",
  "room_id": 1001,
  "user_id": 101,
  "content": "666 前排围观",
  "color": "#ffffff",
  "sent_at": 1765692000000,
  "created_at": 1765692000012
}
```

**AI 房管全房警示 / 系统单播 JSON**（`msg_type` 区分身份：`""` 普通弹幕、`"system"` 限流/禁言单播 `user_id=0`、`"ai"` AI 房管全房警示 `user_id=-1`）：

```json
{
  "msg_id": "019b2a15-2c11-7e30-9a1b-4d5e6f7a8b9c",
  "room_id": 1001,
  "user_id": -1,
  "msg_type": "ai",
  "content": "请勿发送广告引流信息，违规将被临时禁言",
  "color": "#6366f1",
  "created_at": 1765692015000
}
```

---

## 自动化测试验证

```bash
go test -v -count=3 ./...
```

当前核心并发验收用例均已通过：

| 测试用例 | 验证场景 | 结果 |
| :--- | :--- | :--- |
| `TestRoomBroadcastAndIsolation` | 同房间广播、跨房间隔离、防伪造 `room_id`/`user_id` | PASS |
| `TestSlowClientBackpressure` | 同房间存在完全不读的慢客户端，正常客户端连发 400 条弹幕 | PASS（~13-20ms 全收完，零阻塞） |
| `TestConcurrentConnectDisconnectNoGoroutineLeak` | 50 并发长连接跨 5 房间高频进出与空房间回收 | PASS（Goroutine `3 → 3`，零泄漏） |
| `TestHeartbeatTimeoutDisconnectsDeadClient` | 模拟拔网线（忽略 Ping 不回 Pong）触发超时踢出 | PASS（自动断开并回收房间） |
| `TestHistorySaveAndFetchAPI` | 弹幕写入热缓存上限裁剪 + `GET /api/history` 时间正序返回 | PASS |
| `TestRateLimitBlocksBurstAndNotifiesSenderOnly` | 超频连发拦截、仅发送者收到限流提示、同房观众与历史缓存零污染 | PASS |
| `TestCrossNodePubSubBroadcastAndUnsubscribe` | 模拟双节点跨实例互通、零重复推送、离线后房间回收且订阅数归零 | PASS |
| `TestMsgIDOverrideAndKafkaEventPublishing` | 强制生成唯一 UUID v7 覆盖伪造 `msg_id`、异步投递 Kafka、限流拦截不发 MQ | PASS |
| `TestFallbackHistoryReaderBackfillsRedisOnCacheMiss` | Redis 未命中时自动回源 MySQL 并按时间正序回填缓存 | PASS |
| `TestConsumerBatchSizeFlushAndIdempotentDedup` | 满批立刻写库 + 同批重复 `msg_id` 幂等跳过 + 精确 1 次 Offset 提交 | PASS |
| `TestConsumerFlushIntervalTimerAndSkipMalformed` | 未满批 60ms 定时触发刷盘 + 自动跳过损坏 JSON 毒丸消息 | PASS |
| `TestConsumerRetryOnMySQLFailureHoldsOffset` | 模拟 MySQL 连续宕机期间扣住 Offset 退避重试，恢复后零丢失落盘 | PASS |
| `TestConsumerGracefulShutdownFlushesRemaining` | 停机信号触发内存缓冲残余弹幕优雅刷盘与 Offset 提交 | PASS |
| `TestRecordMessageRoundTrip` | `ws.Message` 与 `repo.DanmakuRecord` 毫秒时间戳与默认色无损互转 | PASS |
| `TestSensitiveFilter*`（5 项） | AC 自动机中文/大小写/Emoji/重叠词/`fail` 后缀传播、零分配断言、32 协程并发安全 | PASS |
| `TestSensitiveFilterMasksBroadcastHistoryAndKafka` | 敏感词脱敏在实时广播、历史缓存、Kafka 事件三处全链路一致生效 | PASS |
| `TestRoomBatch*` + `TestFrameRefCount*` + `TestRoomBatchFanoutConcurrentPoolReuse`（6 项） | 单对象直发、批量数组合并、满批提前刷出、池化引用计数与 32 并发复用防踩脏 | PASS |
| `TestBatchBroadcastMergesBurstEndToEnd` | 15 条突发弹幕端到端合并为 1 个 WebSocket 批量帧下发 | PASS |
| `TestMuteStore*`（3 项） | Redis 禁言命中、房间隔离、60~600s TTL 钳制与自动解封、防禁言 `user_id<=0`、断连返回 error | PASS |
| `TestMuteCheckerBlocksMutedUserWithoutPollutionAndFailOpen` | 被禁言用户单播提示且观众/历史/Kafka 零污染；Redis 故障 Fail-Open；伪造 `msg_type="ai"` 强制清空 | PASS |
| `TestAuditRepoCreateValidationAndInsert` & `TestDanmakuRepoRecentByUserOrderAndClamp` | `agent_audit_logs` 校验/512 字截断/写入与 `RecentByUser` 参数钳制及时间正序返回 | PASS |
| `TestCompressBatch*` + `TestAggregatorRuleSkip*` + `TestDispatcherBackpressure*` + `TestConsumerAntiSelfExcitation*`（4 项） | 500 条复读高压缩与引流零丢失、纯水规则跳过、空房回收、1,000 批慢 Worker 背压零泄漏、消费端防自激 | PASS |
| `TestReActEngine*` + `TestToolGuards*` + `TestOpenAICompatClient*` + `TestStorm10K*`（6 项） | Mock LLM 放行/违规全闭环、`MaxSteps=3` 熔断、超时与 503 重试、工具安全守卫、10K 风暴压降 97.2% | PASS |

---

## 项目目录结构

```text
lingmu/
├── cmd/
│   ├── server/
│   │   ├── main.go                    # 接入节点入口：依赖装配（Redis/Mute/Kafka/MySQL/AC/Batch）+ 优雅停机
│   │   └── main_test.go               # 12 项全链路并发/背压/心跳/缓存/限流/禁言/敏感词/批处理/跨节点/MQ/回源测试
│   ├── consumer/
│   │   └── main.go                    # 独立 Kafka 批量落盘消费端入口
│   ├── agent/
│   │   └── main.go                    # 独立异步语义风控房管 Agent 入口（/debug/stats + pprof）
│   └── bench/
│       └── main.go                    # 高并发多房间压测与 pprof 指标采集工具（client / server 双模式）
├── internal/
│   ├── api/
│   │   └── router.go                  # Gin 路由（/ws、/api/history、pprof）与 Cache-Aside 回源
│   ├── ws/
│   │   ├── hub.go                     # 全局房间管理（Double-Check + 依赖注入接口 + 批处理配置）
│   │   ├── room.go                    # 单房间无锁事件循环、100ms/64 条批量聚合、按需订阅与背压分发
│   │   ├── pool.go                    # sync.Pool 引用计数广播帧（Retain/Release + 超大帧防滞留）
│   │   ├── room_test.go               # 批量聚合、池化并发安全单测与 NoPool vs WithPool Benchmark
│   │   ├── client.go                  # 独占 ReadPump / WritePump、UUID v7、限流/脱敏、帧释放与心跳保活
│   │   └── message.go                 # 弹幕消息协议结构体
│   ├── cache/
│   │   ├── redis.go                   # Redis 客户端初始化与启动 Ping 校验
│   │   ├── history.go                 # Redis List Pipeline 热弹幕存储与正序读取
│   │   └── pubsub.go                  # Redis Pub/Sub 跨节点发布与防泄漏订阅
│   ├── guard/
│   │   ├── ratelimit.go               # Redis ZSet + Lua 原子滑动窗口限流器
│   │   ├── mute.go                    # Redis O(1) 房间级临时禁言存储（60~600s 钳制 + Fail-Open）
│   │   ├── mute_test.go               # 内置 RESP2 内存服务的禁言/过期/断连单测
│   │   ├── sensitive.go               # 手写 Aho-Corasick 自动机敏感词过滤（0 alloc 快路径 + 原地打码）
│   │   └── sensitive_test.go          # AC 自动机边界/并发/零分配测试与 1000 词 Benchmark 对比
│   ├── agent/
│   │   ├── aggregator.go              # Per-Room 微批聚合、复读折叠、高风险优先保留与规则预筛
│   │   ├── dispatcher.go              # 有界 WorkerPool、全局信号量、非阻塞背压丢弃与原子指标
│   │   ├── consumer.go                # franz-go 独立消费组 + 防自激过滤 + 优雅停机刷盘
│   │   ├── llm.go                     # 标准库 OpenAI 兼容协议客户端（超时 + 429/5xx 指数退避重试）
│   │   ├── tools.go                   # 5 个风控闭环工具（查历史/禁言/冷却警示/候审词）与安全守卫
│   │   ├── prompt.go                  # 防 Prompt Injection 系统提示词与结构化批次拼装
│   │   ├── engine.go                  # 纯 Go ReAct 循环（MaxSteps=3 熔断 + 审计落盘）
│   │   ├── agent_test.go              # 压缩/规则跳过/空房回收/背压/防自激单测
│   │   └── engine_test.go             # Mock LLM ReAct 闭环/熔断/重试/10K 风暴压测单测
│   ├── mq/
│   │   ├── producer.go                # franz-go 异步微批生产者（按 room_id 分区 + 优雅 Flush）
│   │   ├── consumer.go                # 单协程双触发批量消费者（手动 Offset + 指数退避 + 优雅停机）
│   │   └── consumer_test.go           # 4 项批量落库/幂等/宕机重试/停机刷盘单测
│   └── repo/
│       ├── mysql.go                   # GORM MySQL 连接池与探活初始化
│       ├── danmaku.go                 # danmaku_messages 表模型、批量 INSERT IGNORE、回源与用户历史查证
│       ├── audit.go                   # agent_audit_logs 审计表模型与写入/查询仓储
│       ├── audit_test.go              # 审计写入与 RecentByUser 查询单测
│       └── danmaku_test.go            # 协议与持久化模型转换单测
├── docs/
│   ├── BENCHMARK_REPORT.md            # 全套压测、微基准与 pprof 指标深度解析报告
│   ├── ui_preview.svg                 # GitHub 首页直出白昼直播间界面展示矢量图
│   ├── macro_architecture.svg         # GitHub 首页直出宏观 5 层架构矢量图
│   ├── architecture_diagram.svg       # GitHub 首页直出微观流程架构矢量图
│   └── agent_architecture.svg         # GitHub 首页直出异步 AI 房管 Agent 工作流矢量图
├── web/
│   └── index.html                     # B站 × Apple 极简白昼风格实时直播弹幕室（含 AI 房管徽章样式）
├── ac_automaton_animation.html        # 离线交互式 AC 自动机三阶段原理动画
├── macro_architecture.html            # 本地/在线交互式宏观分层架构图
├── architecture_diagram.html          # 本地/在线交互式微观流程架构图
├── agent_architecture.html            # 本地/在线交互式异步 AI 房管 Agent 工作流架构图
├── flamegraph_report.html             # 本地/在线交互式 CPU + Heap 真实 pprof 火焰图
├── docker-compose.yml                 # 一键启动 Redis 7 + MySQL 8.4 + Kafka 3.9 (KRaft)
├── .air.toml                          # air 热重载配置
├── PROJECT_PLAN.md                    # 14 天架构与压测演进手册
├── AGENT_PLAN.md                      # Day 15~18 异步语义风控房管 Agent 设计与验收手册
├── TASKS.md                           # 每日里程碑清单
└── DEVLOG.md                          # 踩坑与性能排查日志
```

---

## 开发路线图

- [x] **Day 1**：Gin + WebSocket 最小回显闭环与可视化调试台
- [x] **Day 2**：内存 `Hub` + `Room` 多房间隔离广播与身份防伪造
- [x] **Day 3**：读写双协程 + 慢客户端非阻塞背压 + Ping/Pong 心跳 + 空房间零泄漏回收 + `pprof`
- [x] **Day 4A**：Docker Redis 7 + 热弹幕缓存（Pipeline）+ `GET /api/history`（`json.RawMessage`）
- [x] **Day 4B**：Redis ZSet + Lua 原子滑动窗口限流器（超频单播提示 + Fail-Open 降级）
- [x] **Day 4C**：Redis Pub/Sub 跨节点广播（`:8080` / `:8081` 双端口互通与零泄漏退订）
- [x] **Day 6~7**：Kafka 3.9 (KRaft) + `franz-go` 异步削峰 + 独立 `cmd/consumer` 批量幂等落盘 MySQL 8.4 + Cache-Aside 回源
- [x] **Day 8~10**：AC 自动机敏感词过滤（0 alloc 快路径）+ 100ms 批量聚合广播 + `sync.Pool` 引用计数帧复用
- [x] **Day 11~14**：自研压测工具 `cmd/bench` + `pprof` CPU/Heap 剖析 + 优化前后对比报告封版
- [x] **Day 15~18**：异步语义风控房管 Agent（O(1) Redis 禁言 + Per-Room 折叠压缩 + 有界背压 + 纯 Go ReAct 引擎 + 5 工具 + 审计表 + 前端 AI 房管样式）
