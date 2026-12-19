package ws

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	// defaultWriteWait 单次写入消息/控制帧的最大超时时间；超过则判定对端网络卡死并断开
	defaultWriteWait = 10 * time.Second
	// defaultPongWait 等待客户端回复 Pong 的最大窗口；超过该时间没收到 Pong 即踢出连接
	defaultPongWait = 60 * time.Second
	// maxMessageSize 单条弹幕允许的最大字节数（4KB），防止恶意发送超大包打爆内存
	maxMessageSize = 4096
	// clientSendBufSize 单个客户端的异步写缓冲容量（最多积压 256 帧，满则触发背压丢弃）
	clientSendBufSize = 256
)

// Client 封装单条 WebSocket 长连接及其生命周期状态
// 每条连接对应 2 个常驻协程：ReadPump（独占读）+ WritePump（独占写）
type Client struct {
	Conn   *websocket.Conn // 底层 WebSocket 连接（支持 1 读 1 写并发，禁止多写者并发）
	RoomID int64           // 服务端鉴权/解析后的真实房间号（不信任客户端消息体中的值）
	UserID int64           // 服务端鉴权/解析后的真实用户 ID
	Room   *Room           // 当前所属房间指针

	// send 为当前连接的异步下行队列：
	//   - 写入方：仅 Room.Run() 广播时通过非阻塞 select 投递（或 sendNotice 单播系统提示）
	//   - 读取方：仅 Client.WritePump() 顺序取出写入网络并在发送完毕后调用 frame.Release()
	//   - 关闭权：唯一收口在 Room.Run() 的 unregister 分支，杜绝 send on closed channel panic
	send           chan *Frame
	HistorySaver   HistorySaver
	MuteChecker    MuteChecker
	RateLimiter    RateLimiter
	ContentFilter  ContentFilter
	MessageBus     MessageBus
	EventPublisher EventPublisher

	// dropped 统计因写队列满被背压丢弃的弹幕数；使用原子变量避免加锁，退出时再汇总打日志
	dropped atomic.Uint64

	writeWait  time.Duration // 单次写超时
	pongWait   time.Duration // 读/心跳超时
	pingPeriod time.Duration // 服务端主动发 Ping 的周期（必须严格小于 pongWait）
}

// NewClient 初始化一条客户端连接封装（默认超时为 10s 写 / 60s 心跳 / 54s 发 Ping）
func NewClient(conn *websocket.Conn, roomID, userID int64, room *Room) *Client {
	return &Client{
		Conn:       conn,
		RoomID:     roomID,
		UserID:     userID,
		Room:       room,
		send:       make(chan *Frame, clientSendBufSize),
		writeWait:  defaultWriteWait,
		pongWait:   defaultPongWait,
		pingPeriod: (defaultPongWait * 9) / 10, // 54s < 60s，留出 6s 网络往返余量等 Pong 返回
	}
}

// SetTimeouts 覆盖当前连接的读写与心跳超时（主要供单元测试加速验证心跳超时踢人）
func (c *Client) SetTimeouts(writeWait, pongWait time.Duration) {
	c.writeWait = writeWait
	c.pongWait = pongWait
	c.pingPeriod = (pongWait * 9) / 10
}

// Dropped 返回该客户端累计被背压丢弃的弹幕条数
func (c *Client) Dropped() uint64 {
	return c.dropped.Load()
}

// ReadPump 独占当前连接的读协程：
// 1) 持续读取客户端发来的业务消息并驱动 gorilla/websocket 内部解析 Ping/Pong/Close 控制帧
// 2) 通过 PongHandler 刷新 ReadDeadline 实现心跳续期，及时发现“拔网线”等静默断连
// 3) 退出时通过 defer 通知 Room 注销（触发 Room 关闭 c.send，从而联动 WritePump 退出）
func (c *Client) ReadPump() {
	defer func() {
		if c.Room != nil {
			c.Room.Unregister(c) // 通知房间清理并 close(c.send)
		}
		c.Conn.Close() // 确保底层 TCP 连接一定被关闭，防止 fd 泄漏
	}()

	// 限制单帧最大体积，防 OOM 攻击
	c.Conn.SetReadLimit(maxMessageSize)
	// 设置初始读超时：若在 pongWait 内未收到任何 Pong（客户端失联），ReadMessage 会超时返回 err
	_ = c.Conn.SetReadDeadline(time.Now().Add(c.pongWait))
	// 每次收到客户端回复的 Pong 帧，把读超时往后顺延一个 pongWait
	c.Conn.SetPongHandler(func(string) error {
		return c.Conn.SetReadDeadline(time.Now().Add(c.pongWait))
	})

	for {
		// ReadMessage 不仅返回业务数据帧，还在底层自动处理控制帧（触发上面的 PongHandler）
		_, rawMsg, err := c.Conn.ReadMessage()
		if err != nil {
			// 过滤掉正常关闭(1000)、浏览器关标签页(1001)、无状态码关闭(1005)，只记录真正的异常断线
			if websocket.IsUnexpectedCloseError(
				err,
				websocket.CloseNormalClosure,
				websocket.CloseGoingAway,
				websocket.CloseNoStatusReceived,
			) {
				log.Printf("room %d user %d unexpected close: %v", c.RoomID, c.UserID, err)
			}
			break
		}
		c.handleMessage(rawMsg)
	}
}

// WritePump 独占当前连接的写协程：
// gorilla/websocket 严禁多协程并发写同一连接，因此所有下行数据帧、Ping 帧、Close 帧全部收口在此协程串行发送
func (c *Client) WritePump() {
	ticker := time.NewTicker(c.pingPeriod)
	defer func() {
		ticker.Stop()  // 必须 Stop，否则 Ticker 关联的定时器会泄漏
		c.Conn.Close() // 若因写失败/心跳失败提前退出，关闭连接可立刻唤醒阻塞中的 ReadPump 一起退出
	}()

	for {
		select {
		case frame, ok := <-c.send:
			// 每次写网络前重置写超时，避免慢客户端/半开连接导致 WriteMessage 永久卡死
			_ = c.Conn.SetWriteDeadline(time.Now().Add(c.writeWait))
			if !ok {
				// ok == false 表示 Room.Run() 已关闭 c.send（该连接已注销），发关闭帧后优雅退出
				_ = c.Conn.WriteMessage(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
				)
				return
			}
			err := c.Conn.WriteMessage(websocket.TextMessage, frame.Data())
			// 写完网卡后立即释放引用：最后一个读完该帧的协程将其归还 sync.Pool
			frame.Release()
			if err != nil {
				// 写入失败（对端断连或写超时），直接退出并触发 defer Close 联动 ReadPump 清理
				return
			}

		case <-ticker.C:
			// 定时向客户端发送 Ping 控制帧，客户端浏览器/WS 库收到后会自动回复 Pong
			_ = c.Conn.SetWriteDeadline(time.Now().Add(c.writeWait))
			if err := c.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// handleMessage 解析并校验上行弹幕，强制用服务端权威身份覆盖客户端字段后丢给 Room 广播
func (c *Client) handleMessage(rawMsg []byte) {
	var msg Message
	if err := json.Unmarshal(rawMsg, &msg); err != nil {
		log.Printf("room %d user %d invalid json: %v", c.RoomID, c.UserID, err)
		return
	}

	// 去除首尾空白符，拦截纯空格/换行等“幽灵弹幕”
	msg.Content = strings.TrimSpace(msg.Content)
	if msg.Content == "" {
		return
	}

	// 临时禁言检查（限流之前 O(1) 拦截；Redis 异常时 Fail-Open 放行，命中仅单播提示发送者）
	if c.MuteChecker != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		muted, reason, err := c.MuteChecker.IsMuted(ctx, c.RoomID, c.UserID)
		cancel()
		if err != nil {
			log.Printf("room %d user %d mute check error (fail-open): %v", c.RoomID, c.UserID, err)
		} else if muted {
			notice := "您已被 AI 房管临时禁言"
			if reason = strings.TrimSpace(reason); reason != "" {
				notice += "：" + reason
			}
			c.sendNotice(notice)
			return
		}
	}

	// 发言限流检查（Redis 异常时放行降级；超频仅提示发送者本人，不存历史、不广播全房）
	if c.RateLimiter != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		allowed, err := c.RateLimiter.Allow(ctx, c.UserID)
		cancel()
		if err != nil {
			log.Printf("room %d user %d rate limit error: %v", c.RoomID, c.UserID, err)
		} else if !allowed {
			c.sendNotice("发言太快，请稍后再试")
			return
		}
	}

	// 敏感词过滤（限流放行后、序列化/落盘/广播之前统一脱敏，确保全链路一致干净）
	if c.ContentFilter != nil {
		msg.Content, _ = c.ContentFilter.Filter(msg.Content)
	}

	// 强制覆盖 MsgID / RoomID / UserID / MsgType 防伪造，并由服务端统一打权威时间戳
	// 使用时间有序的 UUID v7 作为全链路幂等键（防 Kafka 重试/崩溃重放导致 MySQL 重复入库）
	msg.MsgID = generateMsgID()
	msg.RoomID = c.RoomID
	msg.UserID = c.UserID
	msg.MsgType = MsgTypeDanmaku
	msg.CreatedAt = time.Now().UnixMilli()

	payload, err := json.Marshal(msg)
	if err != nil {
		log.Printf("room %d user %d marshal error: %v", c.RoomID, c.UserID, err)
		return
	}
	if c.HistorySaver != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		if err := c.HistorySaver.Save(ctx, c.RoomID, payload); err != nil {
			log.Printf("消息存储失败 %v", err)
		}
		cancel()
	}
	// 异步投递 Kafka 削峰落库：注意传 context.Background()，不要在返回后立刻 cancel（异步缓冲发送依赖 ctx）
	if c.EventPublisher != nil {
		if err := c.EventPublisher.PublishEvent(context.Background(), c.RoomID, payload); err != nil {
			log.Printf("room %d user %d publish kafka event error: %v", c.RoomID, c.UserID, err)
		}
	}
	if c.MessageBus != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		err := c.MessageBus.Publish(ctx, c.RoomID, payload)
		cancel()
		if err == nil {
			return // 发布成功后由本节点订阅回调触发本地 Broadcast，避免重复推送两次
		}
		log.Printf("room %d user %d publish error (fallback local): %v", c.RoomID, c.UserID, err)
	}
	c.Room.Broadcast(payload)
}

// generateMsgID 生成全局唯一且按时间递增的弹幕 ID（优先 UUID v7，失败降级 UUID v4）
func generateMsgID() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.NewString()
}

// sendNotice 仅向当前客户端单播一条系统提示（非阻塞，不干扰同房其他观众）
func (c *Client) sendNotice(text string) {
	payload, err := json.Marshal(Message{
		RoomID:    c.RoomID,
		UserID:    0,
		MsgType:   MsgTypeSystem,
		Content:   text,
		Color:     "#f59e0b",
		CreatedAt: time.Now().UnixMilli(),
	})
	if err != nil {
		return
	}
	select {
	case c.send <- newStaticFrame(payload):
	default:
	}
}
