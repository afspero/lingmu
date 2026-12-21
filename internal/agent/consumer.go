package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"lingmu/internal/mq"
	"lingmu/internal/ws"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	DefaultConsumerGroup  = "danmaku-agent-moderator"
	DefaultPollMaxRecords = 100
	DefaultPollTimeout    = 250 * time.Millisecond
)

// RecordPoller 抽象 Kafka 消费拉取（便于离线单测替换）
type RecordPoller interface {
	PollRecords(ctx context.Context, maxRecords int) ([][]byte, error)
	Close()
}

type kgoPoller struct{ client *kgo.Client }

func (p *kgoPoller) PollRecords(ctx context.Context, maxRecords int) ([][]byte, error) {
	fetches := p.client.PollRecords(ctx, maxRecords)
	var firstErr error
	fetches.EachError(func(topic string, partition int32, err error) {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return
		}
		log.Printf("agent kafka fetch error (topic=%s partition=%d): %v", topic, partition, err)
		if firstErr == nil {
			firstErr = err
		}
	})
	out := make([][]byte, 0, fetches.NumRecords())
	fetches.EachRecord(func(r *kgo.Record) { out = append(out, r.Value) })
	return out, firstErr
}

func (p *kgoPoller) Close() {
	if p.client != nil {
		p.client.Close()
	}
}

type ConsumerConfig struct {
	Brokers         []string
	Topic           string
	Group           string
	PollMaxRecords  int
	PollTimeout     time.Duration
	ShutdownTimeout time.Duration
}

func (c ConsumerConfig) withDefaults() ConsumerConfig {
	if c.Topic == "" {
		c.Topic = mq.DefaultTopic
	}
	if c.Group == "" {
		c.Group = DefaultConsumerGroup
	}
	if c.PollMaxRecords <= 0 {
		c.PollMaxRecords = DefaultPollMaxRecords
	}
	if c.PollTimeout <= 0 {
		c.PollTimeout = DefaultPollTimeout
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = DefaultShutdownTimeout
	}
	return c
}

type ConsumerStatsSnapshot struct {
	MsgsPolled    uint64 `json:"msgs_polled"`
	MsgsAccepted  uint64 `json:"msgs_accepted"`
	MsgsIgnored   uint64 `json:"msgs_ignored"`
	MsgsMalformed uint64 `json:"msgs_malformed"`
}

// ShouldIgnoreMessage 入口防自激守卫：过滤系统/AI 房管消息、非法房号与空弹幕
func ShouldIgnoreMessage(msg ws.Message) bool {
	return msg.RoomID <= 0 || msg.UserID <= 0 || msg.MsgType != ws.MsgTypeDanmaku || strings.TrimSpace(msg.Content) == ""
}

// Consumer 串联 Kafka 消费 -> 防自激过滤 -> Per-Room 聚合 -> 有界 WorkerPool 调度
type Consumer struct {
	poller     RecordPoller
	aggregator *RoomAggregator
	dispatcher *Dispatcher
	cfg        ConsumerConfig

	polled, accepted, ignored, malformed atomic.Uint64
}

func NewConsumer(ctx context.Context, cfg ConsumerConfig, agg *RoomAggregator, disp *Dispatcher) (*Consumer, error) {
	if len(cfg.Brokers) == 0 || agg == nil || disp == nil {
		return nil, errors.New("brokers, aggregator and dispatcher are required")
	}
	cfg = cfg.withDefaults()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		return nil, fmt.Errorf("create agent kafka client: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx); err != nil {
		client.Close()
		return nil, fmt.Errorf("ping agent kafka brokers %v: %w", cfg.Brokers, err)
	}
	return NewConsumerWithPoller(&kgoPoller{client: client}, cfg, agg, disp), nil
}

func NewConsumerWithPoller(poller RecordPoller, cfg ConsumerConfig, agg *RoomAggregator, disp *Dispatcher) *Consumer {
	return &Consumer{poller: poller, aggregator: agg, dispatcher: disp, cfg: cfg.withDefaults()}
}

func (c *Consumer) Close() {
	if c.poller != nil {
		c.poller.Close()
	}
}

func (c *Consumer) Stats() ConsumerStatsSnapshot {
	return ConsumerStatsSnapshot{
		MsgsPolled:    c.polled.Load(),
		MsgsAccepted:  c.accepted.Load(),
		MsgsIgnored:   c.ignored.Load(),
		MsgsMalformed: c.malformed.Load(),
	}
}

// Run 阻塞消费直到 ctx 取消，随后刷出残余批次并等待 WorkerPool 优雅收尾
func (c *Consumer) Run(ctx context.Context) error {
	c.dispatcher.Start(context.Background())

	for ctx.Err() == nil {
		pollCtx, cancel := context.WithTimeout(ctx, c.cfg.PollTimeout)
		records, err := c.poller.PollRecords(pollCtx, c.cfg.PollMaxRecords)
		cancel()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			log.Printf("agent consumer poll error: %v", err)
		}
		for _, raw := range records {
			c.ingestRaw(raw)
		}
		c.dispatchFlushed(c.aggregator.FlushExpired())
	}

	c.dispatchFlushed(c.aggregator.FlushAll())
	return c.dispatcher.Close(c.cfg.ShutdownTimeout)
}

func (c *Consumer) ingestRaw(raw []byte) {
	c.polled.Add(1)
	var msg ws.Message
	if err := json.Unmarshal(raw, &msg); err != nil {
		c.malformed.Add(1)
		return
	}
	if ShouldIgnoreMessage(msg) {
		c.ignored.Add(1)
		return
	}
	c.accepted.Add(1)

	if batch, skippedRaw := c.aggregator.Add(msg); batch != nil {
		c.dispatcher.Submit(*batch)
	} else if skippedRaw > 0 {
		c.dispatcher.RecordSkipped(1, skippedRaw)
	}
}

func (c *Consumer) dispatchFlushed(batches []ModerationBatch, skippedBatches, skippedRaw int) {
	if skippedBatches > 0 || skippedRaw > 0 {
		c.dispatcher.RecordSkipped(skippedBatches, skippedRaw)
	}
	for _, b := range batches {
		c.dispatcher.Submit(b)
	}
}
