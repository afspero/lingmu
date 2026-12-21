package agent

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultQueueSize       = 128
	DefaultWorkerNum       = 8
	DefaultShutdownTimeout = 10 * time.Second
)

// HandleResult 记录单批审核产生的 Token 消耗
type HandleResult struct {
	PromptTokens     uint64
	CompletionTokens uint64
}

// BatchHandler 抽象单批弹幕审核执行器（8C 注入 ReActEngine）
type BatchHandler interface {
	HandleBatch(ctx context.Context, batch ModerationBatch) (HandleResult, error)
}

type BatchHandlerFunc func(ctx context.Context, batch ModerationBatch) (HandleResult, error)

func (f BatchHandlerFunc) HandleBatch(ctx context.Context, batch ModerationBatch) (HandleResult, error) {
	return f(ctx, batch)
}

type DispatcherConfig struct {
	QueueSize       int
	WorkerNum       int
	MaxConcurrency  int
	ShutdownTimeout time.Duration
}

// MetricsSnapshot 为调度器运行期原子指标快照
type MetricsSnapshot struct {
	BatchesReceived       uint64 `json:"batches_received"`
	BatchesRawMsgs        uint64 `json:"batches_raw_msgs"`
	BatchesCompressedMsgs uint64 `json:"batches_compressed_msgs"`
	BatchesSkipped        uint64 `json:"batches_skipped"`
	SkippedRawMsgs        uint64 `json:"skipped_raw_msgs"`
	BatchesDropped        uint64 `json:"batches_dropped"`
	TasksSucceeded        uint64 `json:"tasks_succeeded"`
	TasksFailed           uint64 `json:"tasks_failed"`
	TokensPrompt          uint64 `json:"tokens_prompt"`
	TokensCompletion      uint64 `json:"tokens_completion"`
	QueueDepth            int    `json:"queue_depth"`
	ActiveWorkers         int64  `json:"active_workers"`
}

// Dispatcher 维护有界队列与固定 WorkerPool，队列满时非阻塞丢弃防 OOM 与消费卡死
type Dispatcher struct {
	cfg     DispatcherConfig
	handler BatchHandler
	queue   chan ModerationBatch
	sem     chan struct{}

	mu         sync.RWMutex
	started    bool
	closed     bool
	cancelWork context.CancelFunc
	wg         sync.WaitGroup

	received, rawMsgs, compMsgs, skipped, skippedRaw, dropped atomic.Uint64
	succeeded, failed, promptTok, compTok                     atomic.Uint64
	activeWorkers                                             atomic.Int64
}

func NewDispatcher(cfg DispatcherConfig, handler BatchHandler) *Dispatcher {
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = DefaultQueueSize
	}
	if cfg.WorkerNum <= 0 {
		cfg.WorkerNum = DefaultWorkerNum
	}
	if cfg.MaxConcurrency <= 0 || cfg.MaxConcurrency > cfg.WorkerNum {
		cfg.MaxConcurrency = cfg.WorkerNum
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
	return &Dispatcher{
		cfg:     cfg,
		handler: handler,
		queue:   make(chan ModerationBatch, cfg.QueueSize),
		sem:     make(chan struct{}, cfg.MaxConcurrency),
	}
}

func (d *Dispatcher) Start(parentCtx context.Context) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.started || d.closed {
		return
	}
	workCtx, cancel := context.WithCancel(parentCtx)
	d.cancelWork = cancel
	d.started = true
	for i := 0; i < d.cfg.WorkerNum; i++ {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			for batch := range d.queue {
				d.processOne(workCtx, batch)
			}
		}()
	}
}

// Submit 非阻塞入队；队满或已关闭则立刻丢弃返回 false
func (d *Dispatcher) Submit(batch ModerationBatch) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		d.dropped.Add(1)
		return false
	}

	d.received.Add(1)
	d.rawMsgs.Add(uint64(batch.RawCount))
	d.compMsgs.Add(uint64(len(batch.Items)))

	select {
	case d.queue <- batch:
		return true
	default:
		d.dropped.Add(1)
		return false
	}
}

func (d *Dispatcher) RecordSkipped(batches, rawMsgs int) {
	if batches > 0 {
		d.skipped.Add(uint64(batches))
	}
	if rawMsgs > 0 {
		d.skippedRaw.Add(uint64(rawMsgs))
	}
}

// Close 关闭队列并在 timeout 内等待在途 Worker 收尾，超时则强制取消
func (d *Dispatcher) Close(timeout time.Duration) error {
	if timeout <= 0 {
		timeout = d.cfg.ShutdownTimeout
	}
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		close(d.queue)
	}
	cancel := d.cancelWork
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		if cancel != nil {
			cancel()
		}
		return nil
	case <-timer.C:
		if cancel != nil {
			cancel()
		}
		<-done
		return context.DeadlineExceeded
	}
}

func (d *Dispatcher) Stats() MetricsSnapshot {
	return MetricsSnapshot{
		BatchesReceived:       d.received.Load(),
		BatchesRawMsgs:        d.rawMsgs.Load(),
		BatchesCompressedMsgs: d.compMsgs.Load(),
		BatchesSkipped:        d.skipped.Load(),
		SkippedRawMsgs:        d.skippedRaw.Load(),
		BatchesDropped:        d.dropped.Load(),
		TasksSucceeded:        d.succeeded.Load(),
		TasksFailed:           d.failed.Load(),
		TokensPrompt:          d.promptTok.Load(),
		TokensCompletion:      d.compTok.Load(),
		QueueDepth:            len(d.queue),
		ActiveWorkers:         d.activeWorkers.Load(),
	}
}

func (d *Dispatcher) processOne(ctx context.Context, batch ModerationBatch) {
	select {
	case d.sem <- struct{}{}:
	case <-ctx.Done():
		d.failed.Add(1)
		return
	}
	d.activeWorkers.Add(1)
	defer func() {
		d.activeWorkers.Add(-1)
		<-d.sem
	}()

	if d.handler == nil {
		d.succeeded.Add(1)
		return
	}
	res, err := d.handler.HandleBatch(ctx, batch)
	d.promptTok.Add(res.PromptTokens)
	d.compTok.Add(res.CompletionTokens)
	if err != nil {
		d.failed.Add(1)
		log.Printf("agent handle batch failed (room=%d raw=%d): %v", batch.RoomID, batch.RawCount, err)
		return
	}
	d.succeeded.Add(1)
}
