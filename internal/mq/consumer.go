package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"lingmu/internal/repo"
	"lingmu/internal/ws"

	"github.com/twmb/franz-go/pkg/kgo"
)

const DefaultConsumerGroup = "danmaku-mysql-writer"

// BatchWriter 抽象批量幂等落库（由 repo.DanmakuRepo 实现）
type BatchWriter interface {
	// BatchInsertIgnore 将一批弹幕幂等写入 MySQL，返回实际新增条数（重复 msg_id 自动跳过）
	BatchInsertIgnore(ctx context.Context, records []repo.DanmakuRecord) (int64, error)
}

// RecordPoller 抽象 Kafka 拉取与手动提交 Offset（默认由 franz-go 实现，方便单测替换）
type RecordPoller interface {
	// PollRecords 从 Kafka 拉取最多 maxRecords 条消息原始字节（受 ctx 超时或取消控制）
	PollRecords(ctx context.Context, maxRecords int) ([][]byte, error)
	// CommitUncommittedOffsets 手动向 Kafka 提交当前已处理批次的消费进度（Offset）
	CommitUncommittedOffsets(ctx context.Context) error
	// Close 关闭底层消费者连接并释放资源
	Close()
}

// kgoPoller 将 franz-go 的 kgo.Client 适配为 RecordPoller 接口
type kgoPoller struct{ client *kgo.Client }

// PollRecords 从 Kafka 批量拉取最多 maxRecords 条消息字节，并过滤正常的超时/取消信号
func (p *kgoPoller) PollRecords(ctx context.Context, maxRecords int) ([][]byte, error) {
	fetches := p.client.PollRecords(ctx, maxRecords)
	var firstErr error
	fetches.EachError(func(topic string, partition int32, err error) {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return
		}
		log.Printf("kafka fetch error (topic=%s partition=%d): %v", topic, partition, err)
		if firstErr == nil {
			firstErr = err
		}
	})
	out := make([][]byte, 0, fetches.NumRecords())
	fetches.EachRecord(func(r *kgo.Record) { out = append(out, r.Value) })
	return out, firstErr
}

// CommitUncommittedOffsets 手动向 Kafka 提交当前已处理批次的 Offset（推进消费进度书签）
func (p *kgoPoller) CommitUncommittedOffsets(ctx context.Context) error {
	return p.client.CommitUncommittedOffsets(ctx)
}

// Close 关闭底层 franz-go Kafka 客户端连接
func (p *kgoPoller) Close() { p.client.Close() }

// ConsumerConfig 消费端配置
type ConsumerConfig struct {
	Brokers        []string
	Topic          string
	Group          string
	BatchSize      int           // 满多少条刷盘（默认 100）
	FlushInterval  time.Duration // 最长等待刷盘窗口（默认 500ms）
	RetryBaseDelay time.Duration // 写库失败初始退避（默认 500ms）
	RetryMaxDelay  time.Duration // 最大退避上限（默认 5s）
}

// withDefaults 为未填写的消费配置项补齐默认值（Topic、消费组、批大小、刷盘窗口与退避时间）
func (c *ConsumerConfig) withDefaults() ConsumerConfig {
	cfg := *c
	if cfg.Topic == "" {
		cfg.Topic = DefaultTopic
	}
	if cfg.Group == "" {
		cfg.Group = DefaultConsumerGroup
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 500 * time.Millisecond
	}
	if cfg.RetryBaseDelay <= 0 {
		cfg.RetryBaseDelay = 500 * time.Millisecond
	}
	if cfg.RetryMaxDelay <= 0 {
		cfg.RetryMaxDelay = 5 * time.Second
	}
	return cfg
}

// Consumer 按「满 N 条 / 超时」批量幂等写 MySQL，写成功才手动提交 Offset
type Consumer struct {
	poller RecordPoller
	writer BatchWriter
	cfg    ConsumerConfig
}

// NewConsumer 创建基于 franz-go 的 Kafka 消费者，禁用自动提交 Offset 并在启动时 Ping 校验连通性
func NewConsumer(ctx context.Context, cfg ConsumerConfig, writer BatchWriter) (*Consumer, error) {
	if len(cfg.Brokers) == 0 || writer == nil {
		return nil, fmt.Errorf("brokers and writer are required")
	}
	cfg = cfg.withDefaults()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),                              // 禁用自动提交，写库成功才手动 Commit
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),    // 新消费组从头消费，不漏积压
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx); err != nil {
		client.Close()
		return nil, fmt.Errorf("ping kafka %v: %w", cfg.Brokers, err)
	}
	return NewConsumerWithPoller(&kgoPoller{client: client}, cfg, writer), nil
}

// NewConsumerWithPoller 使用自定义 RecordPoller 构造 Consumer，便于单元测试注入内存 mock
func NewConsumerWithPoller(poller RecordPoller, cfg ConsumerConfig, writer BatchWriter) *Consumer {
	return &Consumer{poller: poller, writer: writer, cfg: cfg.withDefaults()}
}

// Close 释放消费者持有的底层 Kafka 连接资源
func (c *Consumer) Close() {
	if c != nil && c.poller != nil {
		c.poller.Close()
	}
}

// Run 启动主消费循环，收到 ctx 取消信号时优雅刷完剩余缓冲后退出
func (c *Consumer) Run(ctx context.Context) error {
	buf := make([]repo.DanmakuRecord, 0, c.cfg.BatchSize)
	var batchStart time.Time
	var uncommitted bool

	for ctx.Err() == nil {
		// 空批阻塞等新消息；非空批按剩余刷盘时间设超时，单协程实现「条数+时间」双触发
		pollCtx, cancel := ctx, func() {}
		if len(buf) > 0 {
			pollCtx, cancel = context.WithTimeout(ctx, max(0, c.cfg.FlushInterval-time.Since(batchStart)))
		}
		payloads, err := c.poller.PollRecords(pollCtx, c.cfg.BatchSize-len(buf))
		cancel()

		if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) && len(payloads) == 0 {
			sleepCtx(ctx, 300*time.Millisecond)
			continue
		}

		for _, raw := range payloads {
			uncommitted = true
			var msg ws.Message
			if json.Unmarshal(raw, &msg) != nil || msg.MsgID == "" || msg.RoomID <= 0 || msg.Content == "" {
				log.Printf("skip invalid kafka message")
				continue
			}
			if len(buf) == 0 {
				batchStart = time.Now()
			}
			buf = append(buf, repo.RecordFromMessage(msg))
		}

		// 满批 / 到时 / 全为毒丸消息 -> 批量写库并提交 Offset
		if len(buf) >= c.cfg.BatchSize ||
			(len(buf) > 0 && time.Since(batchStart) >= c.cfg.FlushInterval) ||
			(len(buf) == 0 && uncommitted) {
			if c.flushWithRetry(ctx, buf) == nil {
				buf, batchStart, uncommitted = buf[:0], time.Time{}, false
			}
		}
	}

	// 优雅停机：把内存里剩余弹幕尽力落库并提交 Offset
	if len(buf) > 0 || uncommitted {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := c.flushOnce(shutdownCtx, buf); err != nil {
			log.Printf("shutdown flush failed (offset held, will replay on restart): %v", err)
		}
	}
	return nil
}

// flushOnce 先批量幂等写 MySQL，成功后才手动提交 Offset
func (c *Consumer) flushOnce(ctx context.Context, batch []repo.DanmakuRecord) error {
	start := time.Now()
	var inserted int64
	if len(batch) > 0 {
		wCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		n, err := c.writer.BatchInsertIgnore(wCtx, batch)
		cancel()
		if err != nil {
			return fmt.Errorf("batch insert mysql: %w", err)
		}
		inserted = n
	}

	cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := c.poller.CommitUncommittedOffsets(cCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("commit kafka offsets: %w", err)
	}
	if len(batch) > 0 {
		log.Printf("flushed batch: total=%d inserted=%d skipped_dup=%d cost=%v",
			len(batch), inserted, int64(len(batch))-inserted, time.Since(start))
	}
	return nil
}

// flushWithRetry 写库失败时扣住 Offset 不提交，指数退避重试直到 MySQL 恢复
func (c *Consumer) flushWithRetry(ctx context.Context, batch []repo.DanmakuRecord) error {
	delay := c.cfg.RetryBaseDelay
	for {
		err := c.flushOnce(ctx, batch)
		if err == nil {
			return nil
		}
		log.Printf("flush failed (batch=%d, retry in %v, offset held): %v", len(batch), delay, err)
		if !sleepCtx(ctx, delay) {
			return ctx.Err()
		}
		delay = min(delay*2, c.cfg.RetryMaxDelay)
	}
}

// sleepCtx 可被 ctx 提前打断的休眠函数，用于失败退避或 Broker 抖动等待
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
