package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"
	"time"

	"lingmu/internal/mq"
	"lingmu/internal/repo"
)

// main 独立 Kafka 消费端进程入口：解析参数、连 MySQL/Kafka、运行批量落库循环并支持优雅停机
func main() {
	kafkaAddr := flag.String("kafka", "localhost:9092", "Kafka Broker 地址（逗号分隔）")
	topic := flag.String("topic", mq.DefaultTopic, "消费的 Kafka Topic")
	group := flag.String("group", mq.DefaultConsumerGroup, "Kafka 消费组名")
	mysqlDSN := flag.String("mysql", repo.DefaultMySQLDSN, "MySQL DSN 连接串")
	batchSize := flag.Int("batch", 100, "单批最大写入条数")
	flushInterval := flag.Duration("flush", 500*time.Millisecond, "批量刷盘最大等待窗口")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := repo.NewMySQLDB(ctx, *mysqlDSN)
	if err != nil {
		log.Fatalf("MySQL 连接失败: %v", err)
	}
	danmakuRepo, err := repo.NewDanmakuRepo(db)
	if err != nil {
		log.Fatalf("初始化 DanmakuRepo 失败: %v", err)
	}

	brokers := mq.SplitBrokers(*kafkaAddr)
	consumer, err := mq.NewConsumer(ctx, mq.ConsumerConfig{
		Brokers:       brokers,
		Topic:         *topic,
		Group:         *group,
		BatchSize:     *batchSize,
		FlushInterval: *flushInterval,
	}, danmakuRepo)
	if err != nil {
		log.Fatalf("Kafka Consumer 初始化失败: %v", err)
	}
	defer consumer.Close()

	log.Printf("consumer started (brokers=%v topic=%s group=%s batch=%d flush=%v)",
		brokers, *topic, *group, *batchSize, *flushInterval)
	if err := consumer.Run(ctx); err != nil {
		log.Fatalf("consumer error: %v", err)
	}
}
