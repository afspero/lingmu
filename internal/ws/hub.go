package ws

import (
	"context"
	"sync"
	"time"
)

// Hub 负责管理全服所有活跃直播间（roomID -> *Room）
// 包含 sync.RWMutex，因此所有方法必须使用指针接收者 (*Hub)，禁止值拷贝
type Hub struct {
	mu             sync.RWMutex    // 读写锁：高频查房间并发走 RLock，仅建房/删房时走 Lock
	rooms          map[int64]*Room // 活跃房间表
	HistorySaver   HistorySaver
	MuteChecker    MuteChecker
	RateLimiter    RateLimiter
	ContentFilter  ContentFilter
	MessageBus     MessageBus
	EventPublisher EventPublisher

	batchWindow  time.Duration
	maxBatchSize int
}

type HistorySaver interface {
	Save(ctx context.Context, roomID int64, payload []byte) error
}

// MuteChecker 抽象房间级用户临时禁言查询（如 Redis O(1) GET），返回错误时由调用方 Fail-Open 放行
type MuteChecker interface {
	IsMuted(ctx context.Context, roomID, userID int64) (muted bool, reason string, err error)
}

type RateLimiter interface {
	Allow(ctx context.Context, userID int64) (bool, error)
}

// ContentFilter 抽象敏感词过滤器（如 AC 自动机），在序列化、广播与落盘前对弹幕内容统一脱敏
type ContentFilter interface {
	Filter(text string) (filtered string, hit bool)
}

type MessageBus interface {
	Publish(ctx context.Context, roomID int64, payload []byte) error
	Subscribe(ctx context.Context, roomID int64, onMsg func([]byte)) error
}

// EventPublisher 抽象异步消息队列生产者（Kafka），用于将合规弹幕削峰落盘
type EventPublisher interface {
	PublishEvent(ctx context.Context, roomID int64, payload []byte) error
}

// NewHub 创建全局房间管理器（默认开启 100ms / 64 条批量聚合广播）
func NewHub() *Hub {
	return &Hub{
		rooms:        make(map[int64]*Room),
		batchWindow:  DefaultBatchWindow,
		maxBatchSize: DefaultMaxBatchSize,
	}
}

// GetOrCreateRoom 通过「读写锁 Double-Check」获取或懒创建活跃房间
func (h *Hub) GetOrCreateRoom(roomID int64) *Room {
	// 1. 快路径：加读锁查询，绝大多数已存在房间的请求互不阻塞
	h.mu.RLock()
	if room, ok := h.rooms[roomID]; ok && !room.isClosed() {
		h.mu.RUnlock()
		return room
	}
	h.mu.RUnlock()

	// 2. 慢路径：切换为写锁，并做 Double-Check（防止切换锁瞬间已被其他协程创建）
	h.mu.Lock()
	if room, ok := h.rooms[roomID]; ok && !room.isClosed() {
		h.mu.Unlock()
		return room
	}

	// 3. 确实不存在（或旧房间刚空置关闭）：创建新房间并存入 map，释放锁后再启动协程减少持锁时间
	room := NewRoomWithBatch(roomID, h.MessageBus, h.removeRoom, h.batchWindow, h.maxBatchSize)
	h.rooms[roomID] = room
	h.mu.Unlock()

	go room.Run()
	return room
}

// Join 将客户端安全加入指定房间：
// 若在 GetOrCreateRoom 与 TryRegister 之间的极短窗口内旧房间恰好空置退出，
// TryRegister 会返回 false，此处自动循环重试并创建/进入新房间，彻底避免向已退出房间注册导致的死锁
func (h *Hub) Join(roomID int64, c *Client) *Room {
	c.HistorySaver = h.GetHistorySaver()
	c.MuteChecker = h.GetMuteChecker()
	c.RateLimiter = h.GetRateLimiter()
	c.ContentFilter = h.GetContentFilter()
	c.MessageBus = h.GetMessageBus()
	c.EventPublisher = h.GetEventPublisher()
	for {
		room := h.GetOrCreateRoom(roomID)
		c.Room = room
		if room.TryRegister(c) {
			return room
		}
	}
}

// removeRoom 由空置退出的 Room 回调，从 Hub 中清理索引：
// 必须校验 cur == target（指针比对），防止旧房间延迟执行时误删刚刚同号重建的新房间
func (h *Hub) removeRoom(roomID int64, target *Room) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if cur, ok := h.rooms[roomID]; ok && cur == target {
		delete(h.rooms, roomID)
	}
}

func (h *Hub) SetHistorySaver(s HistorySaver) {
	h.mu.Lock()
	h.HistorySaver = s
	h.mu.Unlock()
}

func (h *Hub) GetHistorySaver() (s HistorySaver) {
	h.mu.RLock()
	s = h.HistorySaver
	h.mu.RUnlock()
	return s
}

func (h *Hub) SetMuteChecker(m MuteChecker) {
	h.mu.Lock()
	h.MuteChecker = m
	h.mu.Unlock()
}

func (h *Hub) GetMuteChecker() MuteChecker {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.MuteChecker
}

func (h *Hub) SetRateLimiter(l RateLimiter) {
	h.mu.Lock()
	h.RateLimiter = l
	h.mu.Unlock()
}

func (h *Hub) GetRateLimiter() RateLimiter {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.RateLimiter
}

func (h *Hub) SetContentFilter(f ContentFilter) {
	h.mu.Lock()
	h.ContentFilter = f
	h.mu.Unlock()
}

func (h *Hub) GetContentFilter() ContentFilter {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.ContentFilter
}

func (h *Hub) SetMessageBus(bus MessageBus) {
	h.mu.Lock()
	h.MessageBus = bus
	h.mu.Unlock()
}

func (h *Hub) GetMessageBus() MessageBus {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.MessageBus
}

func (h *Hub) SetEventPublisher(pub EventPublisher) {
	h.mu.Lock()
	h.EventPublisher = pub
	h.mu.Unlock()
}

func (h *Hub) GetEventPublisher() EventPublisher {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.EventPublisher
}

// SetBatchConfig 配置新建房间的批量聚合参数（window <= 0 时关闭聚合，退回逐条直发，便于压测对比）
func (h *Hub) SetBatchConfig(window time.Duration, maxSize int) {
	if window > 0 && maxSize <= 0 {
		maxSize = DefaultMaxBatchSize
	}
	h.mu.Lock()
	h.batchWindow = window
	h.maxBatchSize = maxSize
	h.mu.Unlock()
}

// GetBatchConfig 读取当前 Hub 的批量聚合配置
func (h *Hub) GetBatchConfig() (time.Duration, int) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.batchWindow, h.maxBatchSize
}

// RoomCount 返回当前活跃房间总数（用于监控与测试验证空房间回收）
func (h *Hub) RoomCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.rooms)
}

// OnlineCount 返回指定房间当前在线人数（房间不存在时返回 0）
func (h *Hub) OnlineCount(roomID int64) int64 {
	h.mu.RLock()
	room, ok := h.rooms[roomID]
	h.mu.RUnlock()
	if !ok {
		return 0
	}
	return room.OnlineCount()
}
