package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"lingmu/internal/agent"
	"lingmu/internal/cache"
	"lingmu/internal/guard"
	"lingmu/internal/mq"
	"lingmu/internal/repo"
)

func main() {
	kafkaAddr := flag.String("kafka", "localhost:9092", "Kafka Broker 地址（逗号分隔）")
	kafkaTopic := flag.String("topic", mq.DefaultTopic, "消费的 Kafka Topic")
	kafkaGroup := flag.String("group", agent.DefaultConsumerGroup, "Agent 独立 Kafka 消费组名")
	redisAddr := flag.String("redis", "localhost:6379", "Redis 地址")
	mysqlDSN := flag.String("mysql", repo.DefaultMySQLDSN, "MySQL DSN（历史查证与审计，置空关闭）")
	llmBaseURL := flag.String("llm-base-url", "https://api.deepseek.com/v1", "OpenAI 兼容接口 BaseURL")
	llmModel := flag.String("llm-model", "deepseek-chat", "大模型名称")
	llmAPIKey := flag.String("llm-api-key", "", "大模型 API Key（默认读取环境变量 AGENT_LLM_API_KEY）")
	workers := flag.Int("workers", agent.DefaultWorkerNum, "并发 Worker 协程数")
	queueSize := flag.Int("queue-size", agent.DefaultQueueSize, "有界任务队列容量")
	window := flag.Duration("window", agent.DefaultBatchWindow, "单房间微批聚合等待窗口")
	maxBatch := flag.Int("max-batch", agent.DefaultMaxBatchSize, "单房间触发立即刷出的弹幕条数")
	statsAddr := flag.String("stats-addr", ":8090", "可观测接口监听地址（/debug/stats 与 pprof，置空关闭）")
	flag.Parse()

	apiKey := strings.TrimSpace(*llmAPIKey)
	if apiKey == "" {
		apiKey = strings.TrimSpace(os.Getenv("AGENT_LLM_API_KEY"))
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 1. Redis：热上下文、临时禁言写入、Pub/Sub 全房警示、冷却与敏感词候选池
	rdb, err := cache.NewRedisClient(ctx, *redisAddr, "", 0)
	if err != nil {
		log.Fatalf("Redis 连接失败: %v", err)
	}
	defer rdb.Close()

	// 2. MySQL：历史发言查证 + 审计表落盘（不可用时降级继续运行，不阻断热风控）
	var (
		userHistory agent.UserHistoryReader
		auditWriter agent.AuditWriter
	)
	if strings.TrimSpace(*mysqlDSN) != "" {
		if db, err := repo.NewMySQLDB(ctx, *mysqlDSN); err != nil {
			log.Printf("MySQL 暂不可用，降级关闭历史查证与审计落盘: %v", err)
		} else {
			if dr, err := repo.NewDanmakuRepo(db); err == nil {
				userHistory = dr
			} else {
				log.Printf("DanmakuRepo 初始化失败: %v", err)
			}
			if ar, err := repo.NewAuditRepo(db); err == nil {
				auditWriter = ar
			} else {
				log.Printf("AuditRepo 初始化失败: %v", err)
			}
		}
	}

	// 3. LLM 客户端 + 5 工具注册 + ReAct 引擎
	llmClient, err := agent.NewOpenAICompatClient(agent.LLMConfig{
		BaseURL: *llmBaseURL,
		APIKey:  apiKey,
		Model:   *llmModel,
	})
	if err != nil {
		log.Fatalf("LLM 客户端初始化失败: %v", err)
	}
	tools := agent.NewToolRegistry(agent.ToolDeps{
		RoomHistory:  cache.NewHistoryStore(rdb, 100),
		UserHistory:  userHistory,
		Muter:        guard.NewMuteStore(rdb),
		Publisher:    cache.NewPubSub(rdb),
		RoomCooldown: agent.NewRedisRoomCooldown(rdb, 15*time.Second),
		Candidates:   agent.NewRedisCandidateStore(rdb),
	})
	engine := agent.NewReActEngine(llmClient, tools, auditWriter, agent.EngineConfig{})

	// 4. 聚合器 + 有界 WorkerPool + Kafka 独立消费组
	agg := agent.NewRoomAggregator(agent.AggregatorConfig{
		MaxBatchSize: *maxBatch,
		Window:       *window,
	})
	disp := agent.NewDispatcher(agent.DispatcherConfig{
		QueueSize: *queueSize,
		WorkerNum: *workers,
	}, engine)
	consumer, err := agent.NewConsumer(ctx, agent.ConsumerConfig{
		Brokers: mq.SplitBrokers(*kafkaAddr),
		Topic:   *kafkaTopic,
		Group:   *kafkaGroup,
	}, agg, disp)
	if err != nil {
		log.Fatalf("Agent Kafka Consumer 初始化失败: %v", err)
	}
	defer consumer.Close()

	// 5. 可观测接口（/debug/stats & /debug/pprof）
	var statsSrv *http.Server
	if addr := strings.TrimSpace(*statsAddr); addr != "" {
		statsSrv = startStatsServer(addr, consumer, agg, disp)
	}

	log.Printf("agent started (kafka=%s topic=%s group=%s model=%s workers=%d window=%v max_batch=%d stats=%s)",
		*kafkaAddr, *kafkaTopic, *kafkaGroup, *llmModel, *workers, *window, *maxBatch, *statsAddr)

	if err := consumer.Run(ctx); err != nil {
		log.Printf("agent consumer exited with warning: %v", err)
	}
	if statsSrv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = statsSrv.Shutdown(shutCtx)
		cancel()
	}
	log.Printf("agent stopped gracefully (stats=%+v)", disp.Stats())
}

func startStatsServer(addr string, c *agent.Consumer, agg *agent.RoomAggregator, d *agent.Dispatcher) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/stats", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"consumer":     c.Stats(),
			"dispatcher":   d.Stats(),
			"active_rooms": agg.RoomCount(),
		})
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("agent stats server error: %v", err)
		}
	}()
	return srv
}
