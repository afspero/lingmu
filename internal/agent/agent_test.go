package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lingmu/internal/ws"
)

func TestCompressBatchDeduplicatesSpamAndPreservesSuspicious(t *testing.T) {
	now := time.Now().UnixMilli()
	msgs := make([]ws.Message, 0, 505)

	// 灌入 500 条复读水弹幕（混合大小写与首尾空白）
	spamVariants := []string{"666", " 666 ", "哈哈哈", "HHH", "hhh", "2333"}
	for i := 0; i < 500; i++ {
		msgs = append(msgs, ws.Message{
			RoomID:    1001,
			UserID:    int64(1000 + i%30),
			Content:   spamVariants[i%len(spamVariants)],
			CreatedAt: now + int64(i),
		})
	}

	// 穿插 5 条隐晦引流/谐音广告弹幕
	suspicious := []string{
		"加v信领福利123456",
		"扣裙 887766 免费进",
		"私聊看主页返现",
		"微x号 abc9988",
		"来电报tg群领外挂",
	}
	for i, text := range suspicious {
		msgs = append(msgs, ws.Message{
			RoomID:    1001,
			UserID:    int64(9001 + i),
			Content:   text,
			CreatedAt: now + 600 + int64(i),
		})
	}

	items := CompressBatch(msgs)
	if len(items) > 10 {
		t.Fatalf("expected compressed items <= 10 (compression > 98%%), got %d", len(items))
	}
	if ShouldSkipBatch(items) {
		t.Fatalf("expected batch containing suspicious promo messages NOT to be skipped")
	}

	gotSet := make(map[string]CompressedItem, len(items))
	for _, it := range items {
		gotSet[it.Content] = it
	}
	for i, want := range suspicious {
		it, ok := gotSet[want]
		if !ok {
			t.Fatalf("suspicious message %q was lost during compression", want)
		}
		if len(it.SampleUsers) != 1 || it.SampleUsers[0] != int64(9001+i) {
			t.Fatalf("suspicious message %q expected user %d, got %v", want, 9001+i, it.SampleUsers)
		}
	}

	// 再验证超上限截断场景：60 条不同无害弹幕 + 5 条高风险引流，上限设为 10 时 5 条引流必须 100% 存活
	overflow := make([]ws.Message, 0, 65)
	for i := 0; i < 60; i++ {
		overflow = append(overflow, ws.Message{
			RoomID:    1001,
			UserID:    int64(2000 + i),
			Content:   fmt.Sprintf("主播讲得不错啊第%d遍", i),
			CreatedAt: now + int64(i),
		})
	}
	for i, text := range suspicious {
		overflow = append(overflow, ws.Message{
			RoomID:    1001,
			UserID:    int64(9500 + i),
			Content:   text,
			CreatedAt: now + 100 + int64(i),
		})
	}
	trimmed := compressBatchWithLimit(overflow, 10, 5)
	if len(trimmed) != 10 {
		t.Fatalf("expected exactly 10 items after truncation, got %d", len(trimmed))
	}
	trimmedSet := make(map[string]struct{}, len(trimmed))
	for _, it := range trimmed {
		trimmedSet[it.Content] = struct{}{}
	}
	for _, want := range suspicious {
		if _, ok := trimmedSet[want]; !ok {
			t.Fatalf("high-risk message %q should survive priority truncation", want)
		}
	}
}

func TestAggregatorRuleSkipAndIdleEviction(t *testing.T) {
	cur := time.Date(2026, 12, 19, 18, 0, 0, 0, time.UTC)
	agg := NewRoomAggregator(AggregatorConfig{
		MaxBatchSize: 5,
		Window:       10 * time.Second,
		IdleTTL:      30 * time.Second,
		NowFunc:      func() time.Time { return cur },
	})

	// 1. 纯水弹幕凑满 5 条：应被规则预筛直接跳过，不产出 LLM 批次
	fillers := []string{"666", "666666", "哈哈哈", "🔥🔥🔥", "yyds"}
	var gotBatch *ModerationBatch
	var skippedRaw int
	for i, text := range fillers {
		b, sk := agg.Add(ws.Message{RoomID: 1001, UserID: int64(10 + i), Content: text})
		if b != nil {
			gotBatch = b
		}
		skippedRaw += sk
	}
	if gotBatch != nil {
		t.Fatalf("expected pure filler batch to be skipped, got %+v", gotBatch)
	}
	if skippedRaw != 5 {
		t.Fatalf("expected skippedRaw=5, got %d", skippedRaw)
	}

	// 2. 房间 1002 收到 1 条有意义弹幕，等待超过 Window 后由 FlushExpired 刷出
	if b, sk := agg.Add(ws.Message{RoomID: 1002, UserID: 20, Content: "大家加v信领免费资料"}); b != nil || sk != 0 {
		t.Fatalf("expected buffered message before window expires")
	}
	if agg.RoomCount() != 2 {
		t.Fatalf("expected 2 tracked rooms, got %d", agg.RoomCount())
	}

	cur = cur.Add(11 * time.Second)
	batches, skippedBatches, _ := agg.FlushExpired()
	if len(batches) != 1 || batches[0].RoomID != 1002 || skippedBatches != 0 {
		t.Fatalf("expected 1 flushed batch for room 1002, got batches=%d skipped=%d", len(batches), skippedBatches)
	}

	// 3. 再推进超过 IdleTTL，两个空房间应被彻底清理，防止长尾内存泄漏
	cur = cur.Add(35 * time.Second)
	batches, _, _ = agg.FlushExpired()
	if len(batches) != 0 {
		t.Fatalf("expected 0 batches on idle eviction, got %d", len(batches))
	}
	if agg.RoomCount() != 0 {
		t.Fatalf("expected RoomCount=0 after idle eviction, got %d", agg.RoomCount())
	}
}

func TestDispatcherBackpressureAndZeroGoroutineLeak(t *testing.T) {
	// 先触发一次 GC 稳定基线协程数
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	blockCh := make(chan struct{})
	var startedWorkers atomic.Int32
	var handled atomic.Uint64

	disp := NewDispatcher(DispatcherConfig{
		QueueSize:       16,
		WorkerNum:       4,
		MaxConcurrency:  4,
		ShutdownTimeout: 3 * time.Second,
	}, BatchHandlerFunc(func(ctx context.Context, batch ModerationBatch) (HandleResult, error) {
		startedWorkers.Add(1)
		select {
		case <-blockCh:
		case <-ctx.Done():
			return HandleResult{}, ctx.Err()
		}
		handled.Add(1)
		return HandleResult{PromptTokens: 10, CompletionTokens: 5}, nil
	}))
	disp.Start(context.Background())

	sampleBatch := ModerationBatch{
		RoomID:   3001,
		RawCount: 50,
		Items:    []CompressedItem{{Content: "加v领福利", Count: 1, SampleUsers: []int64{101}}},
	}

	// 先塞 4 个任务占满全部 4 个慢 Worker
	for i := 0; i < 4; i++ {
		if !disp.Submit(sampleBatch) {
			t.Fatalf("initial submit %d unexpectedly dropped", i)
		}
	}
	deadline := time.Now().Add(time.Second)
	for startedWorkers.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if startedWorkers.Load() != 4 {
		t.Fatalf("expected 4 workers blocked, got %d", startedWorkers.Load())
	}

	// 连续投递 1,000 批任务，验证全非阻塞且在极短时间内全部返回
	start := time.Now()
	const burst = 1000
	accepted := 0
	for i := 0; i < burst; i++ {
		if disp.Submit(sampleBatch) {
			accepted++
		}
	}
	elapsed := time.Since(start)
	if elapsed > 50*time.Millisecond {
		t.Fatalf("expected non-blocking Submit for 1000 batches to finish quickly, took %v", elapsed)
	}

	stats := disp.Stats()
	wantDropped := uint64(burst - accepted)
	if stats.BatchesDropped != wantDropped || stats.BatchesDropped < 950 {
		t.Fatalf("unexpected dropped count: got %d, want %d (accepted=%d)", stats.BatchesDropped, wantDropped, accepted)
	}

	// 放开阻塞并优雅关闭
	close(blockCh)
	if err := disp.Close(3 * time.Second); err != nil {
		t.Fatalf("dispatcher close failed: %v", err)
	}

	finalStats := disp.Stats()
	wantProcessed := uint64(4 + accepted)
	if finalStats.TasksSucceeded != wantProcessed {
		t.Fatalf("expected TasksSucceeded=%d, got %d", wantProcessed, finalStats.TasksSucceeded)
	}
	if finalStats.TokensPrompt != wantProcessed*10 || finalStats.TokensCompletion != wantProcessed*5 {
		t.Fatalf("unexpected token accounting: prompt=%d completion=%d", finalStats.TokensPrompt, finalStats.TokensCompletion)
	}

	// 关闭后 Submit 不应 panic，且直接返回 false
	if disp.Submit(sampleBatch) {
		t.Fatalf("expected Submit after Close to return false")
	}

	// 验证退出后 Goroutine 数回到基线零泄漏
	waitDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDeadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baseGoroutines+1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutine leak detected: base=%d current=%d", baseGoroutines, runtime.NumGoroutine())
}

type slicePoller struct {
	mu      sync.Mutex
	batches [][][]byte
	idx     int
	doneCh  chan struct{}
	closed  bool
}

func newSlicePoller(batches [][][]byte) *slicePoller {
	return &slicePoller{batches: batches, doneCh: make(chan struct{})}
}

func (p *slicePoller) PollRecords(ctx context.Context, _ int) ([][]byte, error) {
	p.mu.Lock()
	if p.idx < len(p.batches) {
		out := p.batches[p.idx]
		p.idx++
		if p.idx == len(p.batches) {
			close(p.doneCh)
		}
		p.mu.Unlock()
		return out, nil
	}
	p.mu.Unlock()

	<-ctx.Done()
	return nil, ctx.Err()
}

func (p *slicePoller) Close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
}

func mustMarshalMsg(t *testing.T, msg ws.Message) []byte {
	t.Helper()
	b, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal msg: %v", err)
	}
	return b
}

func TestConsumerAntiSelfExcitationAndGracefulFlush(t *testing.T) {
	rawRecords := [][]byte{
		// 1. 应被入口过滤的消息（AI 房管、系统消息、伪造 MsgType、损坏 JSON）
		mustMarshalMsg(t, ws.Message{RoomID: 4001, UserID: ws.BotUserID, MsgType: ws.MsgTypeAI, Content: "AI房管警示：请文明发言"}),
		mustMarshalMsg(t, ws.Message{RoomID: 4001, UserID: 0, MsgType: ws.MsgTypeSystem, Content: "发言太快，请稍后再试"}),
		mustMarshalMsg(t, ws.Message{RoomID: 4001, UserID: 101, MsgType: ws.MsgTypeAI, Content: "假冒AI消息"}),
		mustMarshalMsg(t, ws.Message{RoomID: 4001, UserID: 101, MsgType: ws.MsgTypeSystem, Content: "假冒系统消息"}),
		[]byte(`{"broken_json`),
		// 2. 合法普通观众弹幕（未满 MaxBatchSize，依赖停机 FlushAll 优雅刷出）
		mustMarshalMsg(t, ws.Message{RoomID: 4001, UserID: 201, Content: "加v信领福利123456"}),
		mustMarshalMsg(t, ws.Message{RoomID: 4001, UserID: 202, Content: "主播声音真好听啊"}),
		mustMarshalMsg(t, ws.Message{RoomID: 4001, UserID: 203, Content: "加v信领福利123456"}),
	}

	poller := newSlicePoller([][][]byte{rawRecords})
	agg := NewRoomAggregator(AggregatorConfig{
		MaxBatchSize: 50,
		Window:       time.Minute,
	})

	var mu sync.Mutex
	var gotBatches []ModerationBatch
	disp := NewDispatcher(DispatcherConfig{
		QueueSize:       16,
		WorkerNum:       2,
		ShutdownTimeout: 3 * time.Second,
	}, BatchHandlerFunc(func(_ context.Context, batch ModerationBatch) (HandleResult, error) {
		mu.Lock()
		gotBatches = append(gotBatches, batch)
		mu.Unlock()
		return HandleResult{}, nil
	}))

	consumer := NewConsumerWithPoller(poller, ConsumerConfig{
		PollTimeout:     30 * time.Millisecond,
		ShutdownTimeout: 3 * time.Second,
	}, agg, disp)

	ctx, cancel := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- consumer.Run(ctx)
	}()

	// 等首批数据拉完后立即触发优雅停机
	select {
	case <-poller.doneCh:
		time.Sleep(40 * time.Millisecond)
		cancel()
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatalf("timeout waiting for poller to drain")
	}

	if err := <-runErrCh; err != nil {
		t.Fatalf("consumer.Run returned error: %v", err)
	}

	cStats := consumer.Stats()
	if cStats.MsgsPolled != 8 || cStats.MsgsIgnored != 4 || cStats.MsgsMalformed != 1 || cStats.MsgsAccepted != 3 {
		t.Fatalf("unexpected consumer stats: %+v", cStats)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotBatches) != 1 {
		t.Fatalf("expected 1 gracefully flushed batch, got %d", len(gotBatches))
	}
	b := gotBatches[0]
	if b.RoomID != 4001 || b.RawCount != 3 || len(b.Items) != 2 {
		t.Fatalf("unexpected flushed batch: room=%d raw=%d items=%d", b.RoomID, b.RawCount, len(b.Items))
	}
}
