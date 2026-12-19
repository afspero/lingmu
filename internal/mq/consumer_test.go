package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lingmu/internal/repo"
	"lingmu/internal/ws"
)

// memoryPoller 供单元测试模拟 Kafka 分区流与手动 Offset 提交
type memoryPoller struct {
	ch          chan []byte
	commitCount atomic.Int32
	closed      atomic.Bool
}

func newMemoryPoller(buf int) *memoryPoller {
	return &memoryPoller{ch: make(chan []byte, buf)}
}

func (p *memoryPoller) push(msg ws.Message) {
	raw, _ := json.Marshal(msg)
	p.ch <- raw
}

func (p *memoryPoller) pushRaw(raw []byte) {
	p.ch <- raw
}

func (p *memoryPoller) PollRecords(ctx context.Context, maxRecords int) ([][]byte, error) {
	if maxRecords <= 0 {
		maxRecords = 1
	}
	var out [][]byte
	// 阻塞等待至少 1 条记录，或 ctx 超时/取消
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case first := <-p.ch:
		out = append(out, first)
	}
	// 非阻塞尽量贪婪多拉几条，贴近真实 franz-go PollRecords 批量拉取行为
	for len(out) < maxRecords {
		select {
		case item := <-p.ch:
			out = append(out, item)
		default:
			return out, nil
		}
	}
	return out, nil
}

func (p *memoryPoller) CommitUncommittedOffsets(_ context.Context) error {
	p.commitCount.Add(1)
	return nil
}

func (p *memoryPoller) Close() {
	p.closed.Store(true)
}

// memoryBatchWriter 供单元测试模拟 MySQL 唯一索引 INSERT IGNORE 与故障注入
type memoryBatchWriter struct {
	mu           sync.Mutex
	failRemaining int
	batches      int
	seen         map[string]repo.DanmakuRecord
}

func newMemoryBatchWriter(failTimes int) *memoryBatchWriter {
	return &memoryBatchWriter{
		failRemaining: failTimes,
		seen:          make(map[string]repo.DanmakuRecord),
	}
}

func (w *memoryBatchWriter) BatchInsertIgnore(_ context.Context, records []repo.DanmakuRecord) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failRemaining > 0 {
		w.failRemaining--
		return 0, errors.New("simulated mysql connection refused")
	}
	w.batches++
	var inserted int64
	for _, r := range records {
		if _, exists := w.seen[r.MsgID]; exists {
			continue // 模拟 MySQL uk_msg_id + INSERT IGNORE 去重
		}
		w.seen[r.MsgID] = r
		inserted++
	}
	return inserted, nil
}

func (w *memoryBatchWriter) Count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.seen)
}

func (w *memoryBatchWriter) Batches() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.batches
}

func waitCond(t *testing.T, timeout time.Duration, fn func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for: %s", desc)
}

func TestConsumerBatchSizeFlushAndIdempotentDedup(t *testing.T) {
	poller := newMemoryPoller(16)
	writer := newMemoryBatchWriter(0)
	c := NewConsumerWithPoller(poller, ConsumerConfig{
		BatchSize:     5,
		FlushInterval: 2 * time.Second, // 设很长，确保是由满 5 条触发而非超时触发
	}, writer)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	// 推入 5 条消息，其中 msg-2 故意重复一次，验证批量写 + 幂等去重后落库 4 条
	ids := []string{"msg-1", "msg-2", "msg-2", "msg-3", "msg-4"}
	for i, id := range ids {
		poller.push(ws.Message{
			MsgID:     id,
			RoomID:    1001,
			UserID:    int64(i + 1),
			Content:   fmt.Sprintf("hello-%d", i),
			CreatedAt: time.Now().UnixMilli(),
		})
	}

	waitCond(t, 1*time.Second, func() bool {
		return writer.Count() == 4 && poller.commitCount.Load() == 1
	}, "batch of 5 flushed immediately with 4 unique rows and 1 commit")

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("consumer exited with error: %v", err)
	}
}

func TestConsumerFlushIntervalTimerAndSkipMalformed(t *testing.T) {
	poller := newMemoryPoller(16)
	writer := newMemoryBatchWriter(0)
	c := NewConsumerWithPoller(poller, ConsumerConfig{
		BatchSize:     100,
		FlushInterval: 60 * time.Millisecond,
	}, writer)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	// 混入 1 条非法毒丸 JSON + 2 条合法消息（远小于 BatchSize=100），应由 60ms 窗口触发刷盘
	poller.pushRaw([]byte(`{not-valid-json`))
	poller.push(ws.Message{MsgID: "t-1", RoomID: 1001, UserID: 1, Content: "a"})
	poller.push(ws.Message{MsgID: "t-2", RoomID: 1001, UserID: 2, Content: "b"})

	waitCond(t, 1*time.Second, func() bool {
		return writer.Count() == 2 && poller.commitCount.Load() == 1
	}, "timer flush of 2 valid records after 60ms")

	cancel()
	<-done
}

func TestConsumerRetryOnMySQLFailureHoldsOffset(t *testing.T) {
	poller := newMemoryPoller(16)
	// 前 2 次写入模拟 MySQL 宕机报错，第 3 次恢复
	writer := newMemoryBatchWriter(2)
	c := NewConsumerWithPoller(poller, ConsumerConfig{
		BatchSize:      3,
		FlushInterval:  50 * time.Millisecond,
		RetryBaseDelay: 20 * time.Millisecond,
		RetryMaxDelay:  40 * time.Millisecond,
	}, writer)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	for i := 1; i <= 3; i++ {
		poller.push(ws.Message{
			MsgID:   fmt.Sprintf("retry-%d", i),
			RoomID:  2001,
			UserID:  int64(i),
			Content: fmt.Sprintf("msg-%d", i),
		})
	}

	// 重试成功后：3 条全部落库且 Offset 精确提交 1 次（失败期间绝不提前提交）
	waitCond(t, 2*time.Second, func() bool {
		return writer.Count() == 3 && poller.commitCount.Load() == 1
	}, "retry succeeds after 2 failures and commits offset once")

	cancel()
	<-done
}

func TestConsumerGracefulShutdownFlushesRemaining(t *testing.T) {
	poller := newMemoryPoller(16)
	writer := newMemoryBatchWriter(0)
	c := NewConsumerWithPoller(poller, ConsumerConfig{
		BatchSize:     100,
		FlushInterval: 10 * time.Second, // 很长，确保停机前尚未触发定时刷盘
	}, writer)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	poller.push(ws.Message{MsgID: "shut-1", RoomID: 3001, UserID: 1, Content: "bye-1"})
	poller.push(ws.Message{MsgID: "shut-2", RoomID: 3001, UserID: 2, Content: "bye-2"})

	// 等两条消息进入缓冲后立刻发起优雅关闭
	waitCond(t, 1*time.Second, func() bool { return len(poller.ch) == 0 }, "messages pulled into buffer")
	time.Sleep(20 * time.Millisecond)
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("consumer shutdown error: %v", err)
	}
	if writer.Count() != 2 || poller.commitCount.Load() != 1 {
		t.Fatalf("expected 2 flushed records and 1 commit on shutdown, got count=%d commits=%d",
			writer.Count(), poller.commitCount.Load())
	}
}
