package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"lingmu/internal/api"
	"lingmu/internal/cache"
	"lingmu/internal/guard"
	"lingmu/internal/mq"
	"lingmu/internal/repo"
	"lingmu/internal/ws"
)

func main() {
	addr := flag.String("addr", ":8080", "服务监听地址")
	redisAddr := flag.String("redis", "localhost:6379", "Redis 地址")
	kafkaAddr := flag.String("kafka", "localhost:9092", "Kafka 地址（置空关闭异步落盘）")
	kafkaTopic := flag.String("kafka-topic", mq.DefaultTopic, "Kafka Topic")
	mysqlDSN := flag.String("mysql", repo.DefaultMySQLDSN, "MySQL DSN（缓存未命中回源，置空关闭）")
	sensitiveWords := flag.String("sensitive-words", strings.Join(guard.DefaultSensitiveWords(), ","), "敏感词列表（逗号分隔，置空关闭过滤）")
	muteCheck := flag.Bool("mute-check", true, "是否开启 Redis O(1) 临时禁言检查")
	batchWindow := flag.Duration("batch-window", ws.DefaultBatchWindow, "弹幕批量聚合窗口（如 100ms，0 关闭聚合）")
	batchSize := flag.Int("batch-size", ws.DefaultMaxBatchSize, "单帧最大聚合弹幕条数")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 1. Redis：热弹幕缓存 + Lua 限流 + Pub/Sub 跨节点同步
	rdb, err := cache.NewRedisClient(ctx, *redisAddr, "", 0)
	if err != nil {
		log.Fatalf("Redis 连接失败: %v", err)
	}
	defer rdb.Close()

	hub := ws.NewHub()
	hub.SetBatchConfig(*batchWindow, *batchSize)
	store := cache.NewHistoryStore(rdb, 100)
	hub.SetHistorySaver(store)
	if *muteCheck {
		hub.SetMuteChecker(guard.NewMuteStore(rdb))
	}
	hub.SetRateLimiter(guard.NewRateLimiter(rdb, 5, 3*time.Second))
	if words := guard.ParseSensitiveWords(*sensitiveWords); len(words) > 0 {
		hub.SetContentFilter(guard.NewSensitiveFilter(words))
		log.Printf("sensitive filter enabled (words=%d)", len(words))
	}
	hub.SetMessageBus(cache.NewPubSub(rdb))

	// 2. Kafka：异步削峰落盘（退出时 defer Flush 防丢缓冲）
	if brokers := mq.SplitBrokers(*kafkaAddr); len(brokers) > 0 {
		producer, err := mq.NewProducer(ctx, brokers, *kafkaTopic)
		if err != nil {
			log.Fatalf("Kafka Producer 连接失败: %v", err)
		}
		defer producer.Close()
		hub.SetEventPublisher(producer)
	}

	// 3. MySQL：仅作 /api/history 未命中回源，不可用时降级不阻断启动
	historyReader := buildHistoryReader(ctx, *mysqlDSN, store)

	// 4. 启动 HTTP/WS 服务并监听信号优雅停机
	srv := &http.Server{Addr: *addr, Handler: api.NewRouter(hub, historyReader)}
	go func() {
		log.Printf("server listening on %s (redis=%s kafka=%s batch=%v/%d)", *addr, *redisAddr, *kafkaAddr, *batchWindow, *batchSize)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server failed: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func buildHistoryReader(ctx context.Context, dsn string, store *cache.HistoryStore) api.HistoryReader {
	if strings.TrimSpace(dsn) == "" {
		return store
	}
	db, err := repo.NewMySQLDB(ctx, dsn)
	if err != nil {
		log.Printf("MySQL 暂不可用，/api/history 降级为仅读 Redis: %v", err)
		return store
	}
	danmakuRepo, err := repo.NewDanmakuRepo(db)
	if err != nil {
		log.Printf("MySQL 初始化失败，/api/history 降级为仅读 Redis: %v", err)
		return store
	}
	return api.NewFallbackHistoryReader(store, danmakuRepo, store)
}
