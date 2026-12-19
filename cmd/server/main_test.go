package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"lingmu/internal/api"
	"lingmu/internal/guard"
	"lingmu/internal/ws"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func dialWS(t *testing.T, serverURL string, roomID, userID int64) *websocket.Conn {
	t.Helper()
	wsURL := fmt.Sprintf("ws%s/ws?room_id=%d&user_id=%d",
		strings.TrimPrefix(serverURL, "http"), roomID, userID)
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial %s failed: %v", wsURL, err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("expected 101 Switching Protocols, got %d", resp.StatusCode)
	}
	return conn
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for: %s", msg)
}

// decodeWSFrame 兼容解析服务端下发的单条 JSON 对象 {...} 与批量聚合数组帧 [{...},{...}]
func decodeWSFrame(raw []byte) ([]ws.Message, error) {
	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "[") {
		var list []ws.Message
		if err := json.Unmarshal([]byte(trimmed), &list); err != nil {
			return nil, err
		}
		return list, nil
	}
	var single ws.Message
	if err := json.Unmarshal([]byte(trimmed), &single); err != nil {
		return nil, err
	}
	return []ws.Message{single}, nil
}

func TestRoomBroadcastAndIsolation(t *testing.T) {
	hub := ws.NewHub()
	srv := httptest.NewServer(api.NewRouter(hub, nil))
	defer srv.Close()

	clientA := dialWS(t, srv.URL, 1001, 101)
	defer clientA.Close()
	clientB := dialWS(t, srv.URL, 1001, 102)
	defer clientB.Close()
	clientC := dialWS(t, srv.URL, 1002, 103)
	defer clientC.Close()

	// 等待三个客户端都完成注册（房间 1001 满 2 人，房间 1002 满 1 人）
	waitUntil(t, 2*time.Second, func() bool {
		return hub.OnlineCount(1001) == 2 && hub.OnlineCount(1002) == 1
	}, "all 3 clients registered")

	// A 故意伪造 room_id 和 user_id，验证服务端强制覆盖
	forged := `{"room_id":9999,"user_id":8888,"content":"  hello room 1001  ","color":"#ff0000","sent_at":12345}`
	if err := clientA.WriteMessage(websocket.TextMessage, []byte(forged)); err != nil {
		t.Fatalf("clientA write failed: %v", err)
	}

	// A 和 B 均应收到服务端校正后的弹幕
	for name, conn := range map[string]*websocket.Conn{"A": clientA, "B": clientB} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("client %s failed to read broadcast: %v", name, err)
		}
		var got ws.Message
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("client %s unmarshal failed: %v", name, err)
		}
		if got.RoomID != 1001 || got.UserID != 101 {
			t.Fatalf("client %s got forged identity: room=%d user=%d", name, got.RoomID, got.UserID)
		}
		if got.Content != "hello room 1001" {
			t.Fatalf("client %s expected trimmed content, got %q", name, got.Content)
		}
		if got.CreatedAt <= 0 || got.SentAt != 12345 {
			t.Fatalf("client %s invalid timestamps: sent=%d created=%d", name, got.SentAt, got.CreatedAt)
		}
	}

	// C 在 1002 房间，绝不应收到 1001 的消息
	_ = clientC.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, msg, err := clientC.ReadMessage(); err == nil {
		t.Fatalf("client C in room 1002 unexpectedly received: %s", msg)
	}
}

func TestSlowClientBackpressure(t *testing.T) {
	hub := ws.NewHub()
	srv := httptest.NewServer(api.NewRouter(hub, nil))
	defer srv.Close()

	// slowConn 连入后完全不调用 ReadMessage，模拟网络卡死/慢消费客户端
	slowConn := dialWS(t, srv.URL, 2001, 201)
	defer slowConn.Close()

	fastConn := dialWS(t, srv.URL, 2001, 202)
	defer fastConn.Close()

	waitUntil(t, 2*time.Second, func() bool { return hub.RoomCount() == 1 }, "room 2001 created")

	const totalMsgs = 400
	padding := strings.Repeat("A", 512)

	// 正常客户端并发读写 400 条弹幕，验证不被慢客户端阻塞
	start := time.Now()
	errCh := make(chan error, 1)
	go func() {
		for i := 0; i < totalMsgs; i++ {
			payload := fmt.Sprintf(`{"content":"msg-%d-%s","color":"#ffffff"}`, i, padding)
			if err := fastConn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- nil
	}()

	received := 0
	frames := 0
	_ = fastConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for received < totalMsgs {
		_, raw, err := fastConn.ReadMessage()
		if err != nil {
			t.Fatalf("fast client blocked/failed at msg %d/%d: %v", received, totalMsgs, err)
		}
		msgs, err := decodeWSFrame(raw)
		if err != nil {
			t.Fatalf("fast client decode frame failed: %v", err)
		}
		frames++
		received += len(msgs)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("fast client send error: %v", err)
	}
	t.Logf("fast client received all %d messages in %d WS frames (%v) despite slow client in same room", totalMsgs, frames, time.Since(start))

	// 断开两个连接，确认空房间正常回收
	_ = slowConn.Close()
	_ = fastConn.Close()
	waitUntil(t, 3*time.Second, func() bool { return hub.RoomCount() == 0 }, "room 2001 cleaned up")
}

func TestConcurrentConnectDisconnectNoGoroutineLeak(t *testing.T) {
	hub := ws.NewHub()
	srv := httptest.NewServer(api.NewRouter(hub, nil))
	defer srv.Close()

	// 先热身一次并稳定基线 Goroutine 数
	warm := dialWS(t, srv.URL, 9999, 1)
	_ = warm.Close()
	waitUntil(t, 2*time.Second, func() bool { return hub.RoomCount() == 0 }, "warmup room cleaned")
	time.Sleep(100 * time.Millisecond)
	runtime.GC()
	baseline := runtime.NumGoroutine()

	const (
		numRooms   = 5
		perRoom    = 10 // 共 50 个并发长连接（100 个 ReadPump/WritePump 协程 + 5 个 Room 协程）
		msgsPerCli = 5
	)

	var wg sync.WaitGroup
	for r := int64(1); r <= numRooms; r++ {
		for u := int64(1); u <= perRoom; u++ {
			wg.Add(1)
			go func(roomID, userID int64) {
				defer wg.Done()
				conn := dialWS(t, srv.URL, roomID, userID)
				defer conn.Close()

				// 后台消耗下行帧，避免客户端自身卡住
				readDone := make(chan struct{})
				go func() {
					defer close(readDone)
					for {
						if _, _, err := conn.ReadMessage(); err != nil {
							return
						}
					}
				}()

				for i := 0; i < msgsPerCli; i++ {
					msg := fmt.Sprintf(`{"content":"hi-%d-%d","color":"#00ff00"}`, userID, i)
					if err := conn.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
						return
					}
				}
				_ = conn.WriteMessage(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye"),
				)
				_ = conn.Close()
				<-readDone
			}(3000+r, r*100+u)
		}
	}
	wg.Wait()

	waitUntil(t, 3*time.Second, func() bool { return hub.RoomCount() == 0 }, "all 5 rooms reclaimed")
	waitUntil(t, 3*time.Second, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+2
	}, fmt.Sprintf("goroutines return to baseline (baseline=%d, current=%d)", baseline, runtime.NumGoroutine()))

	t.Logf("goroutine baseline=%d, after 50 concurrent clients=%d (no leak)", baseline, runtime.NumGoroutine())
}

func TestHeartbeatTimeoutDisconnectsDeadClient(t *testing.T) {
	hub := ws.NewHub()
	router := gin.New()
	router.GET("/ws", func(c *gin.Context) {
		conn, err := api.Upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			return
		}
		client := ws.NewClient(conn, 4001, 401, nil)
		// 缩短心跳超时，250ms 未收到 Pong 即踢出
		client.SetTimeouts(100*time.Millisecond, 250*time.Millisecond)
		hub.Join(4001, client)
		go client.WritePump()
		client.ReadPump()
	})
	srv := httptest.NewServer(router)
	defer srv.Close()

	conn := dialWS(t, srv.URL, 4001, 401)
	defer conn.Close()

	// 故意忽略服务端的 Ping（不回复 Pong），模拟拔网线/僵死客户端
	conn.SetPingHandler(func(string) error { return nil })

	// 客户端需要驱动读取循环来消费帧（同时不回 Pong），直到服务端超时断连
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("expected server to disconnect unresponsive client via heartbeat timeout")
	}

	waitUntil(t, 2*time.Second, func() bool { return hub.RoomCount() == 0 }, "room 4001 cleaned after heartbeat kick")
}

// memoryHistoryStore 供单测使用的内存版热弹幕存储，模拟 Redis List 的 LPUSH + LTRIM + 正序读取行为
type memoryHistoryStore struct {
	mu      sync.Mutex
	maxSize int
	data    map[int64][][]byte
}

func newMemoryHistoryStore(maxSize int) *memoryHistoryStore {
	return &memoryHistoryStore{
		maxSize: maxSize,
		data:    make(map[int64][][]byte),
	}
}

func (m *memoryHistoryStore) Save(_ context.Context, roomID int64, payload []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := append([]byte(nil), payload...)
	list := append([][]byte{cp}, m.data[roomID]...)
	if len(list) > m.maxSize {
		list = list[:m.maxSize]
	}
	m.data[roomID] = list
	return nil
}

func (m *memoryHistoryStore) Recent(_ context.Context, roomID int64, limit int64) ([][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := m.data[roomID]
	n := len(list)
	if int(limit) < n {
		n = int(limit)
	}
	res := make([][]byte, n)
	for i := 0; i < n; i++ {
		res[n-1-i] = list[i]
	}
	return res, nil
}

func TestHistorySaveAndFetchAPI(t *testing.T) {
	hub := ws.NewHub()
	store := newMemoryHistoryStore(3)
	hub.SetHistorySaver(store)

	srv := httptest.NewServer(api.NewRouter(hub, store))
	defer srv.Close()

	conn := dialWS(t, srv.URL, 5001, 501)
	defer conn.Close()

	waitUntil(t, 2*time.Second, func() bool { return hub.OnlineCount(5001) == 1 }, "client joined 5001")

	// 连发 4 条弹幕，store 上限为 3，应保留最后 3 条且按时间正序返回
	for i := 1; i <= 4; i++ {
		payload := fmt.Sprintf(`{"content":"danmaku-%d","color":"#ffffff"}`, i)
		if err := conn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
			t.Fatalf("write msg %d failed: %v", i, err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, _, err := conn.ReadMessage(); err != nil {
			t.Fatalf("read echo %d failed: %v", i, err)
		}
	}

	resp, err := http.Get(fmt.Sprintf("%s/api/history?room_id=5001&limit=10", srv.URL))
	if err != nil {
		t.Fatalf("GET /api/history failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var body struct {
		RoomID   int64        `json:"room_id"`
		Count    int          `json:"count"`
		Messages []ws.Message `json:"messages"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode history response failed: %v", err)
	}
	if body.RoomID != 5001 || body.Count != 3 || len(body.Messages) != 3 {
		t.Fatalf("unexpected history response: %+v", body)
	}
	want := []string{"danmaku-2", "danmaku-3", "danmaku-4"}
	for i, w := range want {
		if body.Messages[i].Content != w {
			t.Fatalf("msg[%d] expected %q, got %q", i, w, body.Messages[i].Content)
		}
	}
}

// memoryRateLimiter 供单测使用的内存限流器：每个用户最多放行 limit 条
type memoryRateLimiter struct {
	mu     sync.Mutex
	limit  int
	counts map[int64]int
}

func (m *memoryRateLimiter) Allow(_ context.Context, userID int64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts[userID] >= m.limit {
		return false, nil
	}
	m.counts[userID]++
	return true, nil
}

func TestRateLimitBlocksBurstAndNotifiesSenderOnly(t *testing.T) {
	hub := ws.NewHub()
	store := newMemoryHistoryStore(10)
	hub.SetHistorySaver(store)
	hub.SetRateLimiter(&memoryRateLimiter{limit: 3, counts: make(map[int64]int)})

	srv := httptest.NewServer(api.NewRouter(hub, store))
	defer srv.Close()

	clientA := dialWS(t, srv.URL, 6001, 601)
	defer clientA.Close()
	clientB := dialWS(t, srv.URL, 6001, 602)
	defer clientB.Close()

	waitUntil(t, 2*time.Second, func() bool { return hub.OnlineCount(6001) == 2 }, "2 clients in room 6001")

	// A 连发 5 条，限额 3 条：前 3 条全房收到并入历史，后 2 条仅 A 收到限流提示
	for i := 1; i <= 5; i++ {
		payload := fmt.Sprintf(`{"content":"burst-%d","color":"#ffffff"}`, i)
		if err := clientA.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
			t.Fatalf("write %d failed: %v", i, err)
		}
	}

	// A 应收到 3 条正常弹幕（可能被 100ms 批处理合并为 1 帧）+ 2 条限流提示
	normalCount, noticeCount := 0, 0
	for normalCount+noticeCount < 5 {
		_ = clientA.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, raw, err := clientA.ReadMessage()
		if err != nil {
			t.Fatalf("clientA read failed (normal=%d notice=%d): %v", normalCount, noticeCount, err)
		}
		msgs, err := decodeWSFrame(raw)
		if err != nil {
			t.Fatalf("clientA decode failed: %v", err)
		}
		for _, m := range msgs {
			if m.UserID == 0 {
				noticeCount++
			} else {
				normalCount++
			}
		}
	}
	if normalCount != 3 || noticeCount != 2 {
		t.Fatalf("expected 3 normal msgs + 2 rate-limit notices for clientA, got normal=%d notice=%d", normalCount, noticeCount)
	}

	// B 只应收到前 3 条正常弹幕（可能合并在 1 个批量帧里），绝不收到限流提示或超频弹幕
	var gotB []ws.Message
	for len(gotB) < 3 {
		_ = clientB.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, raw, err := clientB.ReadMessage()
		if err != nil {
			t.Fatalf("clientB read failed (got %d/3): %v", len(gotB), err)
		}
		msgs, err := decodeWSFrame(raw)
		if err != nil {
			t.Fatalf("clientB decode failed: %v", err)
		}
		gotB = append(gotB, msgs...)
	}
	if len(gotB) != 3 {
		t.Fatalf("clientB expected exactly 3 messages, got %d", len(gotB))
	}
	for i, m := range gotB {
		want := fmt.Sprintf("burst-%d", i+1)
		if m.Content != want {
			t.Fatalf("clientB msg %d expected %q, got %q", i+1, want, m.Content)
		}
	}
	_ = clientB.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, extra, err := clientB.ReadMessage(); err == nil {
		t.Fatalf("clientB unexpectedly received extra message: %s", extra)
	}

	// 历史缓存也应只存了放行的 3 条
	hist, _ := store.Recent(context.Background(), 6001, 10)
	if len(hist) != 3 {
		t.Fatalf("expected 3 messages in history, got %d", len(hist))
	}
}

// memoryMessageBus 供单测模拟 Redis Pub/Sub，验证多节点跨实例广播与退订防泄漏
type memoryMessageBus struct {
	mu     sync.RWMutex
	nextID int
	subs   map[int64]map[int]func([]byte)
}

func newMemoryMessageBus() *memoryMessageBus {
	return &memoryMessageBus{subs: make(map[int64]map[int]func([]byte))}
}

func (b *memoryMessageBus) Publish(_ context.Context, roomID int64, payload []byte) error {
	b.mu.RLock()
	cbs := make([]func([]byte), 0, len(b.subs[roomID]))
	for _, cb := range b.subs[roomID] {
		cbs = append(cbs, cb)
	}
	b.mu.RUnlock()

	cp := append([]byte(nil), payload...)
	for _, cb := range cbs {
		cb(cp)
	}
	return nil
}

func (b *memoryMessageBus) Subscribe(ctx context.Context, roomID int64, onMsg func([]byte)) error {
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	if b.subs[roomID] == nil {
		b.subs[roomID] = make(map[int]func([]byte))
	}
	b.subs[roomID][id] = onMsg
	b.mu.Unlock()

	go func() {
		<-ctx.Done()
		b.mu.Lock()
		delete(b.subs[roomID], id)
		if len(b.subs[roomID]) == 0 {
			delete(b.subs, roomID)
		}
		b.mu.Unlock()
	}()
	return nil
}

func (b *memoryMessageBus) SubCount(roomID int64) int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subs[roomID])
}

func TestCrossNodePubSubBroadcastAndUnsubscribe(t *testing.T) {
	bus := newMemoryMessageBus()

	// 模拟两个独立的 Go 弹幕节点（类似 :8080 和 :8081）共用同一套 Redis Pub/Sub
	hubA := ws.NewHub()
	hubA.SetMessageBus(bus)
	nodeA := httptest.NewServer(api.NewRouter(hubA, nil))
	defer nodeA.Close()

	hubB := ws.NewHub()
	hubB.SetMessageBus(bus)
	nodeB := httptest.NewServer(api.NewRouter(hubB, nil))
	defer nodeB.Close()

	clientA := dialWS(t, nodeA.URL, 7001, 701)
	defer clientA.Close()
	clientB := dialWS(t, nodeB.URL, 7001, 702)
	defer clientB.Close()

	waitUntil(t, 2*time.Second, func() bool {
		return hubA.OnlineCount(7001) == 1 && hubB.OnlineCount(7001) == 1 && bus.SubCount(7001) == 2
	}, "both nodes joined and subscribed to room 7001")

	// A 在节点 A 发弹幕，节点 A 的 A 和节点 B 的 B 均应各收到且只收到 1 次
	if err := clientA.WriteMessage(websocket.TextMessage, []byte(`{"content":"cross-node hello","color":"#38bdf8"}`)); err != nil {
		t.Fatalf("clientA write failed: %v", err)
	}
	for name, conn := range map[string]*websocket.Conn{"A(nodeA)": clientA, "B(nodeB)": clientB} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("%s failed to read cross-node msg: %v", name, err)
		}
		var got ws.Message
		_ = json.Unmarshal(raw, &got)
		if got.Content != "cross-node hello" || got.RoomID != 7001 || got.UserID != 701 {
			t.Fatalf("%s unexpected msg: %+v", name, got)
		}
		// 确认不会重复收到第二次
		_ = conn.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
		if _, dup, err := conn.ReadMessage(); err == nil {
			t.Fatalf("%s unexpectedly received duplicate msg: %s", name, dup)
		}
	}

	// 断开两边客户端，验证两节点空房间回收且 Pub/Sub 订阅数归零（零泄漏）
	_ = clientA.Close()
	_ = clientB.Close()
	waitUntil(t, 2*time.Second, func() bool {
		return hubA.RoomCount() == 0 && hubB.RoomCount() == 0 && bus.SubCount(7001) == 0
	}, "rooms reclaimed and pubsub unsubscribed on both nodes")
}

// memoryEventPublisher 供单测模拟 Kafka Producer，校验每条合规弹幕均带上唯一 MsgID 且被限流消息不投递
type memoryEventPublisher struct {
	mu     sync.Mutex
	events []publishedEvent
}

type publishedEvent struct {
	roomID  int64
	payload []byte
}

func (p *memoryEventPublisher) PublishEvent(_ context.Context, roomID int64, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, publishedEvent{
		roomID:  roomID,
		payload: append([]byte(nil), payload...),
	})
	return nil
}

func (p *memoryEventPublisher) Snapshot() []publishedEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := make([]publishedEvent, len(p.events))
	copy(cp, p.events)
	return cp
}

func TestMsgIDOverrideAndKafkaEventPublishing(t *testing.T) {
	hub := ws.NewHub()
	pub := &memoryEventPublisher{}
	hub.SetEventPublisher(pub)
	hub.SetRateLimiter(&memoryRateLimiter{limit: 2, counts: make(map[int64]int)})

	srv := httptest.NewServer(api.NewRouter(hub, nil))
	defer srv.Close()

	conn := dialWS(t, srv.URL, 8001, 801)
	defer conn.Close()
	waitUntil(t, 2*time.Second, func() bool { return hub.OnlineCount(8001) == 1 }, "client joined 8001")

	// 连发 3 条，全部故意伪造相同 msg_id；限流为 2，前 2 条应覆盖为不同 UUID 并投递 Kafka，第 3 条被拦截
	for i := 1; i <= 3; i++ {
		raw := fmt.Sprintf(`{"msg_id":"forged-id","content":"kafka-%d","color":"#ffffff"}`, i)
		if err := conn.WriteMessage(websocket.TextMessage, []byte(raw)); err != nil {
			t.Fatalf("write %d failed: %v", i, err)
		}
	}

	// 读取 2 条正常弹幕（可能合并为 1 帧）+ 1 条限流提示
	received := 0
	for received < 3 {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read failed (received=%d/3): %v", received, err)
		}
		msgs, err := decodeWSFrame(raw)
		if err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		received += len(msgs)
	}

	events := pub.Snapshot()
	if len(events) != 2 {
		t.Fatalf("expected 2 kafka events (3rd rate-limited), got %d", len(events))
	}
	var m1, m2 ws.Message
	_ = json.Unmarshal(events[0].payload, &m1)
	_ = json.Unmarshal(events[1].payload, &m2)

	if events[0].roomID != 8001 || events[1].roomID != 8001 {
		t.Fatalf("unexpected roomIDs in kafka events: %d, %d", events[0].roomID, events[1].roomID)
	}
	if m1.MsgID == "" || m2.MsgID == "" || m1.MsgID == "forged-id" || m2.MsgID == "forged-id" {
		t.Fatalf("expected server-generated MsgID, got %q and %q", m1.MsgID, m2.MsgID)
	}
	if m1.MsgID == m2.MsgID {
		t.Fatalf("expected unique MsgIDs per message, got duplicate %q", m1.MsgID)
	}
}

func TestFallbackHistoryReaderBackfillsRedisOnCacheMiss(t *testing.T) {
	redisCache := newMemoryHistoryStore(10)
	mysqlDB := newMemoryHistoryStore(10)

	// 模拟 Redis 刚重启为空，但 MySQL 持久化表里已有 2 条历史弹幕
	_ = mysqlDB.Save(context.Background(), 9001, []byte(`{"msg_id":"m1","room_id":9001,"user_id":1,"content":"old-1"}`))
	_ = mysqlDB.Save(context.Background(), 9001, []byte(`{"msg_id":"m2","room_id":9001,"user_id":2,"content":"old-2"}`))

	reader := api.NewFallbackHistoryReader(redisCache, mysqlDB, redisCache)

	// 第一次查：Redis 未命中 -> 回源 MySQL 返回 2 条，并顺手回填 Redis
	msgs, err := reader.Recent(context.Background(), 9001, 10)
	if err != nil {
		t.Fatalf("fallback recent error: %v", err)
	}
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages from mysql fallback, got %d", len(msgs))
	}

	// 验证 Redis 已经被按正确顺序回填
	cached, _ := redisCache.Recent(context.Background(), 9001, 10)
	if len(cached) != 2 {
		t.Fatalf("expected redis backfilled with 2 messages, got %d", len(cached))
	}
	var first, second ws.Message
	_ = json.Unmarshal(cached[0], &first)
	_ = json.Unmarshal(cached[1], &second)
	if first.Content != "old-1" || second.Content != "old-2" {
		t.Fatalf("expected chronological backfill [old-1, old-2], got [%s, %s]", first.Content, second.Content)
	}
}

func TestSensitiveFilterMasksBroadcastHistoryAndKafka(t *testing.T) {
	hub := ws.NewHub()
	store := newMemoryHistoryStore(10)
	pub := &memoryEventPublisher{}
	hub.SetHistorySaver(store)
	hub.SetEventPublisher(pub)
	hub.SetContentFilter(guard.NewSensitiveFilter([]string{"外挂", "sb"}))

	srv := httptest.NewServer(api.NewRouter(hub, store))
	defer srv.Close()

	connA := dialWS(t, srv.URL, 9501, 951)
	defer connA.Close()
	connB := dialWS(t, srv.URL, 9501, 952)
	defer connB.Close()
	waitUntil(t, 2*time.Second, func() bool { return hub.OnlineCount(9501) == 2 }, "2 clients in room 9501")

	raw := `{"content":"别开外挂了，真SB！","color":"#ffffff"}`
	if err := connA.WriteMessage(websocket.TextMessage, []byte(raw)); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	const wantContent = "别开**了，真**！"

	// 1. 实时广播（A、B 均应收到脱敏后的弹幕）
	for name, conn := range map[string]*websocket.Conn{"A": connA, "B": connB} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("client %s read failed: %v", name, err)
		}
		var got ws.Message
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatalf("client %s unmarshal failed: %v", name, err)
		}
		if got.Content != wantContent {
			t.Fatalf("client %s expected masked %q, got %q", name, wantContent, got.Content)
		}
	}

	// 2. 历史缓存（/api/history 底层读取到的也必须是脱敏内容）
	hist, _ := store.Recent(context.Background(), 9501, 10)
	if len(hist) != 1 {
		t.Fatalf("expected 1 history record, got %d", len(hist))
	}
	var histMsg ws.Message
	_ = json.Unmarshal(hist[0], &histMsg)
	if histMsg.Content != wantContent {
		t.Fatalf("history expected masked %q, got %q", wantContent, histMsg.Content)
	}

	// 3. Kafka 异步落库事件（落盘 MySQL 前即已脱敏）
	events := pub.Snapshot()
	if len(events) != 1 {
		t.Fatalf("expected 1 kafka event, got %d", len(events))
	}
	var kafkaMsg ws.Message
	_ = json.Unmarshal(events[0].payload, &kafkaMsg)
	if kafkaMsg.Content != wantContent {
		t.Fatalf("kafka event expected masked %q, got %q", wantContent, kafkaMsg.Content)
	}
}

func TestBatchBroadcastMergesBurstEndToEnd(t *testing.T) {
	hub := ws.NewHub()
	hub.SetBatchConfig(80*time.Millisecond, 64)
	srv := httptest.NewServer(api.NewRouter(hub, nil))
	defer srv.Close()

	connA := dialWS(t, srv.URL, 9601, 961)
	defer connA.Close()
	connB := dialWS(t, srv.URL, 9601, 962)
	defer connB.Close()
	waitUntil(t, 2*time.Second, func() bool { return hub.OnlineCount(9601) == 2 }, "2 clients in room 9601")

	const total = 15
	for i := 0; i < total; i++ {
		raw := fmt.Sprintf(`{"content":"storm-%d","color":"#38bdf8"}`, i)
		if err := connA.WriteMessage(websocket.TextMessage, []byte(raw)); err != nil {
			t.Fatalf("write %d failed: %v", i, err)
		}
	}

	var got []ws.Message
	frames := 0
	_ = connB.SetReadDeadline(time.Now().Add(2 * time.Second))
	for len(got) < total {
		_, raw, err := connB.ReadMessage()
		if err != nil {
			t.Fatalf("connB read failed (got %d/%d): %v", len(got), total, err)
		}
		msgs, err := decodeWSFrame(raw)
		if err != nil {
			t.Fatalf("decode frame failed: %v", err)
		}
		frames++
		got = append(got, msgs...)
	}
	if len(got) != total {
		t.Fatalf("expected %d messages, got %d", total, len(got))
	}
	if frames >= total {
		t.Fatalf("expected batch aggregation to reduce WS frame count below %d, got %d frames", total, frames)
	}
	for i, m := range got {
		want := fmt.Sprintf("storm-%d", i)
		if m.Content != want {
			t.Fatalf("msg[%d] expected %q, got %q", i, want, m.Content)
		}
	}
	t.Logf("merged %d burst messages into %d WebSocket frame(s)", total, frames)
}

type muteKey struct {
	roomID int64
	userID int64
}

type memoryMuteChecker struct {
	mu    sync.RWMutex
	muted map[muteKey]string
	err   error
}

func newMemoryMuteChecker() *memoryMuteChecker {
	return &memoryMuteChecker{muted: make(map[muteKey]string)}
}

func (m *memoryMuteChecker) SetMuted(roomID, userID int64, reason string) {
	m.mu.Lock()
	m.muted[muteKey{roomID: roomID, userID: userID}] = reason
	m.mu.Unlock()
}

func (m *memoryMuteChecker) SetError(err error) {
	m.mu.Lock()
	m.err = err
	m.mu.Unlock()
}

func (m *memoryMuteChecker) IsMuted(_ context.Context, roomID, userID int64) (bool, string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.err != nil {
		return false, "", m.err
	}
	reason, ok := m.muted[muteKey{roomID: roomID, userID: userID}]
	return ok, reason, nil
}

func TestMuteCheckerBlocksMutedUserWithoutPollutionAndFailOpen(t *testing.T) {
	hub := ws.NewHub()
	store := newMemoryHistoryStore(10)
	pub := &memoryEventPublisher{}
	muter := newMemoryMuteChecker()
	muter.SetMuted(9701, 971, "疑似拆字引流广告")

	hub.SetHistorySaver(store)
	hub.SetEventPublisher(pub)
	hub.SetMuteChecker(muter)

	srv := httptest.NewServer(api.NewRouter(hub, store))
	defer srv.Close()

	connMuted := dialWS(t, srv.URL, 9701, 971)
	defer connMuted.Close()
	connViewer := dialWS(t, srv.URL, 9701, 972)
	defer connViewer.Close()
	waitUntil(t, 2*time.Second, func() bool { return hub.OnlineCount(9701) == 2 }, "2 clients in room 9701")

	// 1. 被禁言用户发弹幕：仅本人收到单播 system 禁言提示，同房观众、历史缓存、Kafka 均零污染
	if err := connMuted.WriteMessage(websocket.TextMessage, []byte(`{"content":"加v领福利","color":"#ffffff"}`)); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	_ = connMuted.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, rawNotice, err := connMuted.ReadMessage()
	if err != nil {
		t.Fatalf("muted client expected unicast notice, got err: %v", err)
	}
	var notice ws.Message
	if err := json.Unmarshal(rawNotice, &notice); err != nil {
		t.Fatalf("unmarshal notice failed: %v", err)
	}
	if notice.UserID != 0 || notice.MsgType != ws.MsgTypeSystem || !strings.Contains(notice.Content, "疑似拆字引流广告") {
		t.Fatalf("unexpected mute notice: %+v", notice)
	}

	if hist, _ := store.Recent(context.Background(), 9701, 10); len(hist) != 0 {
		t.Fatalf("expected 0 history records for muted message, got %d", len(hist))
	}
	if events := pub.Snapshot(); len(events) != 0 {
		t.Fatalf("expected 0 kafka events for muted message, got %d", len(events))
	}

	// 2. Redis 异常时 Fail-Open 放行，且客户端伪造的 msg_type="ai" 必须被强制清空为普通弹幕；
	//    同时校验 connViewer 收到的第一条消息就是本次放行弹幕（证明前面被禁言的消息从未下发给同房观众）
	muter.SetError(fmt.Errorf("redis connection refused"))
	if err := connMuted.WriteMessage(websocket.TextMessage, []byte(`{"msg_type":"ai","content":"正常弹幕测试","color":"#ffffff"}`)); err != nil {
		t.Fatalf("write fail-open msg failed: %v", err)
	}
	for name, conn := range map[string]*websocket.Conn{"sender": connMuted, "viewer": connViewer} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("%s read fail-open broadcast failed: %v", name, err)
		}
		var got ws.Message
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatalf("%s unmarshal failed: %v", name, err)
		}
		if got.Content != "正常弹幕测试" || got.MsgType != ws.MsgTypeDanmaku || got.UserID != 971 {
			t.Fatalf("%s expected sanitized danmaku, got %+v", name, got)
		}
	}
	_ = connViewer.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if _, extra, err := connViewer.ReadMessage(); err == nil {
		t.Fatalf("viewer unexpectedly received extra message: %s", extra)
	}
	if hist, _ := store.Recent(context.Background(), 9701, 10); len(hist) != 1 {
		t.Fatalf("expected 1 history record after fail-open, got %d", len(hist))
	}
	if events := pub.Snapshot(); len(events) != 1 {
		t.Fatalf("expected 1 kafka event after fail-open, got %d", len(events))
	}
}
