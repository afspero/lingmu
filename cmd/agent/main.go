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
	llmAPIKey := flag.String("llm-api-key", "", "大模型 API Key（默认读取环境变量 AGENT_LLM_API_KEY，也可启动后在网页配置）")
	workers := flag.Int("workers", agent.DefaultWorkerNum, "并发 Worker 协程数")
	queueSize := flag.Int("queue-size", agent.DefaultQueueSize, "有界任务队列容量")
	window := flag.Duration("window", agent.DefaultBatchWindow, "单房间微批聚合等待窗口")
	maxBatch := flag.Int("max-batch", agent.DefaultMaxBatchSize, "单房间触发立即刷出的弹幕条数")
	statsAddr := flag.String("stats-addr", ":8090", "管理与观测接口监听地址（/api/agent/*、/debug/stats 与 pprof）")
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

	// 3. LLM 客户端 + 5 工具注册 + ReAct 引擎（未配 Key 且非本地 Ollama 时默认待机，等待界面热配置）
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
	if apiKey == "" && !isLocalURL(*llmBaseURL) {
		engine.SetEnabled(false)
		log.Printf("未配置 API Key，AI 房管默认待机；请在前端界面点击「🤖 AI 房管」配置后热生效")
	}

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

	// 5. 控制与观测服务（/api/agent/config、/api/agent/test、/debug/stats、pprof）
	var ctrlSrv *http.Server
	if addr := strings.TrimSpace(*statsAddr); addr != "" {
		ctrlSrv = startControlServer(addr, consumer, agg, disp, llmClient, engine)
	}

	log.Printf("agent started (kafka=%s topic=%s group=%s model=%s enabled=%v workers=%d ctrl=%s)",
		*kafkaAddr, *kafkaTopic, *kafkaGroup, *llmModel, engine.IsEnabled(), *workers, *statsAddr)

	if err := consumer.Run(ctx); err != nil {
		log.Printf("agent consumer exited with warning: %v", err)
	}
	if ctrlSrv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = ctrlSrv.Shutdown(shutCtx)
		cancel()
	}
	log.Printf("agent stopped gracefully (stats=%+v)", disp.Stats())
}

func isLocalURL(u string) bool {
	low := strings.ToLower(strings.TrimSpace(u))
	return strings.Contains(low, "localhost") || strings.Contains(low, "127.0.0.1")
}

func startControlServer(
	addr string,
	c *agent.Consumer,
	agg *agent.RoomAggregator,
	d *agent.Dispatcher,
	llm *agent.OpenAICompatClient,
	engine *agent.ReActEngine,
) *http.Server {
	srv := &http.Server{Addr: addr, Handler: newControlHandler(c, agg, d, llm, engine)}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("agent control server error: %v", err)
		}
	}()
	return srv
}

func newControlHandler(
	c *agent.Consumer,
	agg *agent.RoomAggregator,
	d *agent.Dispatcher,
	llm *agent.OpenAICompatClient,
	engine *agent.ReActEngine,
) http.Handler {
	mux := http.NewServeMux()

	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}

	withCORS := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next(w, r)
		}
	}

	buildConfigResp := func() map[string]any {
		view := llm.ConfigView()
		return map[string]any{
			"enabled":        engine.IsEnabled(),
			"base_url":       view.BaseURL,
			"model":          view.Model,
			"has_api_key":    view.HasAPIKey,
			"api_key_masked": view.APIKeyMasked,
			"active_rooms":   agg.RoomCount(),
			"dispatcher":     d.Stats(),
			"consumer":       c.Stats(),
		}
	}

	mux.HandleFunc("/api/agent/config", withCORS(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			writeJSON(w, http.StatusOK, buildConfigResp())
		case http.MethodPost:
			var req struct {
				Enabled  *bool  `json:"enabled"`
				BaseURL  string `json:"base_url"`
				Model    string `json:"model"`
				APIKey   string `json:"api_key"`
				ClearKey bool   `json:"clear_key"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json payload"})
				return
			}
			if err := llm.UpdateConfig(req.BaseURL, req.Model, req.APIKey, req.ClearKey); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			if req.Enabled != nil {
				engine.SetEnabled(*req.Enabled)
			}
			log.Printf("agent config hot-reloaded via UI (model=%s enabled=%v)", req.Model, engine.IsEnabled())
			writeJSON(w, http.StatusOK, buildConfigResp())
		default:
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		}
	}))

	mux.HandleFunc("/api/agent/test", withCORS(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
			return
		}
		var req struct {
			BaseURL string `json:"base_url"`
			Model   string `json:"model"`
			APIKey  string `json:"api_key"`
		}
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req)

		start := time.Now()
		tctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
		defer cancel()
		reply, err := llm.TestConnection(tctx, req.BaseURL, req.Model, req.APIKey)
		latencyMs := time.Since(start).Milliseconds()
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]any{"ok": false, "latency_ms": latencyMs, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "latency_ms": latencyMs, "reply": reply})
	}))

	mux.HandleFunc("/debug/stats", withCORS(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"enabled":      engine.IsEnabled(),
			"consumer":     c.Stats(),
			"dispatcher":   d.Stats(),
			"active_rooms": agg.RoomCount(),
		})
	}))
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return mux
}
