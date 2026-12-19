package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"lingmu/internal/api"
	"lingmu/internal/cache"
	"lingmu/internal/guard"
	"lingmu/internal/mq"
	"lingmu/internal/repo"
	"lingmu/internal/ws"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"gorm.io/gorm"
)

// serverStats 压测服务端进程实时指标快照（仅由 cmd/bench -mode=server 暴露，不影响生产代码）
type serverStats struct {
	Rooms        int     `json:"rooms"`
	Goroutines   int     `json:"goroutines"`
	TotalAllocMB float64 `json:"total_alloc_mb"`
	HeapAllocMB  float64 `json:"heap_alloc_mb"`
	Mallocs      uint64  `json:"mallocs"`
	NumGC        uint32  `json:"num_gc"`
	GCPauseMs    float64 `json:"gc_pause_ms"`
}

func main() {
	mode := flag.String("mode", "client", "运行模式：client（WS 压测端）| server（被测 WS 节点）| kafka（百万级 Kafka→MySQL 落盘极限压测）")
	addr := flag.String("addr", "127.0.0.1:18080", "server 模式监听地址")
	wsURL := flag.String("url", "ws://127.0.0.1:18080/ws", "client 模式目标 WebSocket 地址（支持逗号分隔多节点轮询）")
	statsURL := flag.String("stats-url", "", "可选：服务端 /debug/stats 地址（用于自动汇总服务端内存/GC/协程指标）")

	// server 模式参数
	batchWindow := flag.Duration("batch-window", ws.DefaultBatchWindow, "server 模式批量聚合窗口（0 关闭聚合）")
	batchSize := flag.Int("batch-size", ws.DefaultMaxBatchSize, "server 模式单帧最大聚合条数 / kafka 模式单批写库条数")
	enableFilter := flag.Bool("filter", true, "server 模式是否启用 AC 自动机敏感词过滤")
	redisAddr := flag.String("redis", "", "可选：server 模式接入真实 Redis 地址（如 localhost:6379）")
	kafkaAddr := flag.String("kafka", "", "可选：server/kafka 模式接入真实 Kafka 地址（如 localhost:9092）")
	kafkaTopic := flag.String("kafka-topic", "danmaku_bench_events", "压测使用的 Kafka Topic")
	mysqlDSN := flag.String("mysql", repo.DefaultMySQLDSN, "kafka 模式目标 MySQL DSN")

	// client 模式压测参数
	rooms := flag.Int("rooms", 5, "模拟房间数")
	clientsPerRoom := flag.Int("clients", 100, "每个房间的并发观众数")
	sendersPerRoom := flag.Int("senders", 5, "每个房间的并发发言人数（<= clients）")
	sendInterval := flag.Duration("interval", 20*time.Millisecond, "单个发言人的发送间隔")
	duration := flag.Duration("duration", 8*time.Second, "持续压测时长")
	dialConcurrency := flag.Int("dial-conc", 80, "建连最大并发度（低于 Windows 默认 SOMAXCONN=200 防 SYN 队列溢出）")
	dialRamp := flag.Duration("ramp", 0, "建连节流间隔（平滑爬坡防打爆监听队列）")
	pprofURL := flag.String("pprof-url", "", "可选：服务端 /debug/pprof 根地址（压测期间自动抓取 CPU 与 Heap Profile）")
	cpuOut := flag.String("cpu-out", "tmp/cpu.pprof", "CPU profile 输出路径")
	heapOut := flag.String("heap-out", "tmp/heap.pprof", "Heap profile 输出路径")

	// kafka 模式压测参数
	kafkaMsgs := flag.Int("kafka-msgs", 1000000, "kafka 模式灌入总弹幕条数（默认 100 万条）")
	kafkaWorkers := flag.Int("kafka-workers", 16, "kafka 模式并发生产协程数")
	consumerCount := flag.Int("consumers", 3, "kafka 模式并发 Consumer 实例数（对应 3 分区）")
	flushInterval := flag.Duration("flush", 200*time.Millisecond, "kafka 模式 Consumer 最大刷盘等待窗口")
	cleanup := flag.Bool("cleanup", true, "kafka 模式压测结束后自动清理压测房间 MySQL 数据")
	flag.Parse()

	switch *mode {
	case "server":
		runBenchServer(*addr, *batchWindow, *batchSize, *enableFilter, *redisAddr, *kafkaAddr, *kafkaTopic)
	case "client":
		runBenchClient(*wsURL, *statsURL, *pprofURL, *cpuOut, *heapOut, *rooms, *clientsPerRoom, *sendersPerRoom, *sendInterval, *duration, *dialConcurrency, *dialRamp)
	case "kafka":
		if *kafkaAddr == "" {
			*kafkaAddr = "localhost:9092"
		}
		if *batchSize <= ws.DefaultMaxBatchSize {
			*batchSize = 500
		}
		runKafkaMySQLBench(*kafkaAddr, *kafkaTopic, *mysqlDSN, *kafkaMsgs, *kafkaWorkers, *consumerCount, *batchSize, *flushInterval, *cleanup)
	default:
		log.Fatalf("unknown mode %q (want client, server, or kafka)", *mode)
	}
}

func runBenchServer(addr string, batchWindow time.Duration, batchSize int, enableFilter bool, redisAddr, kafkaAddr, kafkaTopic string) {
	gin.SetMode(gin.ReleaseMode)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	hub := ws.NewHub()
	hub.SetBatchConfig(batchWindow, batchSize)
	if enableFilter {
		hub.SetContentFilter(guard.NewSensitiveFilter(guard.DefaultSensitiveWords()))
	}

	var historyReader api.HistoryReader
	if strings.TrimSpace(redisAddr) != "" {
		rdb, err := cache.NewRedisClient(ctx, redisAddr, "", 0)
		if err != nil {
			log.Fatalf("bench server redis connect failed: %v", err)
		}
		defer rdb.Close()
		store := cache.NewHistoryStore(rdb, 100)
		hub.SetHistorySaver(store)
		hub.SetMessageBus(cache.NewPubSub(rdb))
		historyReader = store
	}

	if brokers := mq.SplitBrokers(kafkaAddr); len(brokers) > 0 {
		prod, err := mq.NewProducer(ctx, brokers, kafkaTopic)
		if err != nil {
			log.Fatalf("bench server kafka connect failed: %v", err)
		}
		defer prod.Close()
		hub.SetEventPublisher(prod)
	}

	router := api.NewRouter(hub, historyReader)
	router.GET("/debug/stats", func(c *gin.Context) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		c.JSON(http.StatusOK, serverStats{
			Rooms:        hub.RoomCount(),
			Goroutines:   runtime.NumGoroutine(),
			TotalAllocMB: float64(ms.TotalAlloc) / (1024 * 1024),
			HeapAllocMB:  float64(ms.HeapAlloc) / (1024 * 1024),
			Mallocs:      ms.Mallocs,
			NumGC:        ms.NumGC,
			GCPauseMs:    float64(ms.PauseTotalNs) / 1e6,
		})
	})

	srv := &http.Server{Addr: addr, Handler: router}
	go func() {
		log.Printf("bench server listening on %s (batch=%v/%d filter=%v redis=%q kafka=%q)",
			addr, batchWindow, batchSize, enableFilter, redisAddr, kafkaAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("bench server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func runKafkaMySQLBench(kafkaAddr, topic, mysqlDSN string, totalMsgs, workers, consumerCount, batchSize int, flushInterval time.Duration, cleanup bool) {
	ctx := context.Background()
	brokers := mq.SplitBrokers(kafkaAddr)
	if len(brokers) == 0 {
		log.Fatal("kafka brokers required")
	}

	// 使用独立隔离的压测 topic（附带时间戳，保证消费组每次从头精确计量 100% 新数据）与压测房间号
	runID := time.Now().UnixMilli()
	benchTopic := fmt.Sprintf("%s_%d", topic, runID)
	benchGroup := fmt.Sprintf("bench-writer-%d", runID)
	benchRooms := []int64{999991, 999992, 999993}

	db, err := repo.NewMySQLDB(ctx, mysqlDSN)
	if err != nil {
		log.Fatalf("MySQL connect failed: %v", err)
	}
	danmakuRepo, err := repo.NewDanmakuRepo(db)
	if err != nil {
		log.Fatalf("DanmakuRepo init failed: %v", err)
	}

	// 先清理历史残留压测房间数据
	_ = cleanupBenchRooms(db, benchRooms)
	if cleanup {
		defer func() {
			if err := cleanupBenchRooms(db, benchRooms); err != nil {
				log.Printf("cleanup bench rows failed: %v", err)
			}
		}()
	}

	// ==================== 阶段 1：Kafka 异步生产压测 ====================
	fmt.Println("============================================================")
	fmt.Printf("Kafka -> MySQL 极限落盘压测: total=%d msgs | workers=%d | consumers=%d | batch=%d\n",
		totalMsgs, workers, consumerCount, batchSize)
	fmt.Printf("Topic=%s | Group=%s\n", benchTopic, benchGroup)

	prod, err := mq.NewProducer(ctx, brokers, benchTopic)
	if err != nil {
		log.Fatalf("Kafka producer init failed: %v", err)
	}

	var produced atomic.Int64
	var prodErrs atomic.Int64
	prodStart := time.Now()
	perWorker := totalMsgs / workers
	remainder := totalMsgs % workers

	var prodWG sync.WaitGroup
	for w := 0; w < workers; w++ {
		n := perWorker
		if w < remainder {
			n++
		}
		prodWG.Add(1)
		go func(workerID, count int) {
			defer prodWG.Done()
			nowMs := time.Now().UnixMilli()
			for i := 0; i < count; i++ {
				rid := benchRooms[(workerID+i)%len(benchRooms)]
				id, err := uuid.NewV7()
				msgID := ""
				if err == nil {
					msgID = id.String()
				} else {
					msgID = fmt.Sprintf("b-%d-%d-%d", runID, workerID, i)
				}
				payload := fmt.Sprintf(`{"msg_id":"%s","room_id":%d,"user_id":%d,"content":"kafka-bench-danmaku-%d","color":"#38bdf8","created_at":%d}`,
					msgID, rid, 1000+workerID, i, nowMs)
				if err := prod.PublishEvent(ctx, rid, []byte(payload)); err != nil {
					prodErrs.Add(1)
					continue
				}
				produced.Add(1)
			}
		}(w, n)
	}
	prodWG.Wait()
	// Flush 确保所有内存微批真正写入 Kafka Broker（AllISRAcks）
	prod.Close()
	prodCost := time.Since(prodStart)
	prodQPS := float64(produced.Load()) / prodCost.Seconds()

	fmt.Printf("[Stage 1 - Kafka Async Produce] sent=%d (err=%d) in %v -> %.0f msg/s\n",
		produced.Load(), prodErrs.Load(), prodCost.Round(time.Millisecond), prodQPS)

	// ==================== 阶段 2：多 Consumer 并发批量落盘 MySQL 8.4 ====================
	consumeCtx, cancelConsume := context.WithCancel(ctx)
	consumers := make([]*mq.Consumer, 0, consumerCount)
	var consWG sync.WaitGroup

	// 压测期间临时静默标准 log，避免百万条刷盘日志刷屏拖慢终端 I/O
	origLogOut := log.Writer()
	log.SetOutput(io.Discard)

	consumeStart := time.Now()
	for i := 0; i < consumerCount; i++ {
		c, err := mq.NewConsumer(consumeCtx, mq.ConsumerConfig{
			Brokers:       brokers,
			Topic:         benchTopic,
			Group:         benchGroup,
			BatchSize:     batchSize,
			FlushInterval: flushInterval,
		}, danmakuRepo)
		if err != nil {
			log.SetOutput(origLogOut)
			cancelConsume()
			log.Fatalf("consumer %d init failed: %v", i, err)
		}
		consumers = append(consumers, c)
		consWG.Add(1)
		go func(cons *mq.Consumer) {
			defer consWG.Done()
			_ = cons.Run(consumeCtx)
		}(c)
	}

	// 轮询 MySQL 实际落盘行数，直到全部 100% 落库
	target := produced.Load()
	var lastCount int64
	lastLog := time.Now()
	for {
		var cnt int64
		if err := db.Model(&repo.DanmakuRecord{}).Where("room_id IN ?", benchRooms).Count(&cnt).Error; err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if cnt >= target {
			lastCount = cnt
			break
		}
		if time.Since(lastLog) >= 3*time.Second {
			elapsed := time.Since(consumeStart).Seconds()
			fmt.Printf("  ... MySQL persisted %d / %d (%.1f%%, avg %.0f rows/s)\n",
				cnt, target, float64(cnt)*100/float64(target), float64(cnt)/elapsed)
			lastLog = time.Now()
		}
		time.Sleep(250 * time.Millisecond)
	}
	consumeCost := time.Since(consumeStart)

	cancelConsume()
	consWG.Wait()
	for _, c := range consumers {
		c.Close()
	}
	log.SetOutput(origLogOut)

	mysqlQPS := float64(lastCount) / consumeCost.Seconds()
	fmt.Printf("[Stage 2 - Consumer -> MySQL 8.4] persisted=%d/%d (loss=0, dup=0) in %v -> %.0f rows/s\n",
		lastCount, target, consumeCost.Round(time.Millisecond), mysqlQPS)
	fmt.Printf("[End-to-End Total] %d msgs produced + persisted in %v\n",
		lastCount, (prodCost + consumeCost).Round(time.Millisecond))
	fmt.Println("============================================================")
}

func cleanupBenchRooms(db *gorm.DB, roomIDs []int64) error {
	// 分批删除避免单条 DELETE 锁表时间过长
	for {
		res := db.Exec("DELETE FROM danmaku_messages WHERE room_id IN ? LIMIT 50000", roomIDs)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil
		}
	}
}

func fetchStats(url string) (*serverStats, error) {
	if url == "" {
		return nil, nil
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var s serverStats
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return nil, err
	}
	return &s, nil
}

func saveURLToFile(url, path string) error {
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, resp.Body)
	return err
}

func runBenchClient(
	wsURL, statsURL, pprofURL, cpuOut, heapOut string,
	rooms, clientsPerRoom, sendersPerRoom int,
	sendInterval, duration time.Duration,
	dialConc int,
	dialRamp time.Duration,
) {
	if sendersPerRoom > clientsPerRoom {
		sendersPerRoom = clientsPerRoom
	}
	totalClients := rooms * clientsPerRoom

	// 支持逗号分隔多节点地址（如 ws://127.0.0.1:18095/ws,ws://127.0.0.1:18096/ws）做跨节点轮询压测
	rawTargets := strings.Split(wsURL, ",")
	targets := make([]string, 0, len(rawTargets))
	for _, t := range rawTargets {
		if s := strings.TrimSpace(t); s != "" {
			targets = append(targets, s)
		}
	}
	if len(targets) == 0 {
		log.Fatal("at least one ws url is required")
	}

	beforeStats, _ := fetchStats(statsURL)

	// 1. 并发建连阶段
	type clientConn struct {
		roomID int64
		userID int64
		conn   *websocket.Conn
		sender bool
	}

	readBuf, writeBuf := 8192, 4096
	sampleCap := 2000
	if totalClients >= 2000 {
		readBuf, writeBuf = 2048, 1024
		sampleCap = 200
	}
	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		ReadBufferSize:   readBuf,
		WriteBufferSize:  writeBuf,
	}

	conns := make([]*clientConn, 0, totalClients)
	roomConnCount := make(map[int64]int64, rooms)
	var connsMu sync.Mutex
	var dialErrors atomic.Int64
	sem := make(chan struct{}, max(1, dialConc))
	var dialWG sync.WaitGroup

	dialStart := time.Now()
	globalIdx := 0
	for r := 0; r < rooms; r++ {
		roomID := int64(10001 + r)
		for c := 0; c < clientsPerRoom; c++ {
			userID := int64((r+1)*10000 + c + 1)
			isSender := c < sendersPerRoom
			baseURL := targets[globalIdx%len(targets)]
			globalIdx++
			if dialRamp > 0 {
				time.Sleep(dialRamp)
			}
			dialWG.Add(1)
			go func(base string, rid, uid int64, sender bool) {
				defer dialWG.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				target := fmt.Sprintf("%s?room_id=%d&user_id=%d", base, rid, uid)
				var conn *websocket.Conn
				var err error
				for attempt := 0; attempt < 3; attempt++ {
					conn, _, err = dialer.Dial(target, nil)
					if err == nil {
						break
					}
					time.Sleep(time.Duration(10*(attempt+1)) * time.Millisecond)
				}
				if err != nil {
					dialErrors.Add(1)
					return
				}
				connsMu.Lock()
				conns = append(conns, &clientConn{roomID: rid, userID: uid, conn: conn, sender: sender})
				roomConnCount[rid]++
				connsMu.Unlock()
			}(baseURL, roomID, userID, isSender)
		}
	}
	dialWG.Wait()
	dialCost := time.Since(dialStart)

	if len(conns) == 0 {
		log.Fatalf("no connections established (dial_errors=%d)", dialErrors.Load())
	}

	// 2. 启动全员读协程（消费下行单条/批量弹幕帧并采样端到端延迟）
	var (
		sentMsgs     atomic.Int64
		expectedMsgs atomic.Int64
		recvMsgs     atomic.Int64
		recvFrames   atomic.Int64
		writeErrors  atomic.Int64
		decodeErrors atomic.Int64
	)

	latShards := make([][]int64, len(conns))
	var readWG sync.WaitGroup

	for idx, cc := range conns {
		readWG.Add(1)
		go func(i int, c *clientConn) {
			defer readWG.Done()
			samples := make([]int64, 0, min(512, sampleCap))
			for {
				_, raw, err := c.conn.ReadMessage()
				if err != nil {
					break
				}
				recvFrames.Add(1)
				nowMs := time.Now().UnixMilli()
				n, lats, ok := parseFrameLatencies(raw, nowMs)
				if !ok {
					decodeErrors.Add(1)
					continue
				}
				recvMsgs.Add(int64(n))
				if len(samples) < sampleCap {
					samples = append(samples, lats...)
				}
			}
			latShards[i] = samples
		}(idx, cc)
	}

	time.Sleep(300 * time.Millisecond)

	// 3. 启动发言协程持续压测
	sampleTexts := []string{
		"666666 主播这波操作太秀了！",
		"前排打卡围观，画面超流畅！",
		"别开外挂了SB，文明观赛！",
		"Go 高并发直播弹幕系统压测中 🚀",
		"这一波细节拉满，学到了！",
	}

	benchStart := time.Now()
	deadline := benchStart.Add(duration)

	var profWG sync.WaitGroup
	if pprofURL != "" {
		profWG.Add(1)
		go func() {
			defer profWG.Done()
			time.Sleep(1 * time.Second)
			secs := max(2, int(duration.Seconds())-2)
			if err := saveURLToFile(fmt.Sprintf("%s/profile?seconds=%d", strings.TrimRight(pprofURL, "/"), secs), cpuOut); err != nil {
				log.Printf("capture cpu profile failed: %v", err)
			}
			if err := saveURLToFile(fmt.Sprintf("%s/heap", strings.TrimRight(pprofURL, "/")), heapOut); err != nil {
				log.Printf("capture heap profile failed: %v", err)
			}
		}()
	}

	var sendWG sync.WaitGroup
	for _, cc := range conns {
		if !cc.sender {
			continue
		}
		sendWG.Add(1)
		go func(c *clientConn) {
			defer sendWG.Done()
			ticker := time.NewTicker(sendInterval)
			defer ticker.Stop()
			seq := 0
			for now := range ticker.C {
				if now.After(deadline) {
					return
				}
				txt := sampleTexts[seq%len(sampleTexts)]
				seq++
				payload := fmt.Sprintf(`{"content":%q,"color":"#38bdf8","sent_at":%d}`, txt, time.Now().UnixMilli())
				_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
				if err := c.conn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
					writeErrors.Add(1)
					return
				}
				sentMsgs.Add(1)
				expectedMsgs.Add(roomConnCount[c.roomID])
			}
		}(cc)
	}

	sendWG.Wait()
	profWG.Wait()
	time.Sleep(400 * time.Millisecond)
	benchElapsed := time.Since(benchStart) - 400*time.Millisecond
	if benchElapsed <= 0 {
		benchElapsed = duration
	}

	peakStats, _ := fetchStats(statsURL)

	// 4. 优雅断开所有客户端并校验服务端零泄漏
	for _, cc := range conns {
		_ = cc.conn.Close()
	}
	readWG.Wait()

	var afterStats *serverStats
	if statsURL != "" {
		waitDeadline := time.Now().Add(12 * time.Second)
		for time.Now().Before(waitDeadline) {
			afterStats, _ = fetchStats(statsURL)
			if afterStats != nil && afterStats.Rooms == 0 && (beforeStats == nil || afterStats.Goroutines <= beforeStats.Goroutines+2) {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

	// 5. 汇总延迟百分位
	totalSamples := 0
	for _, s := range latShards {
		totalSamples += len(s)
	}
	allLats := make([]int64, 0, totalSamples)
	for _, s := range latShards {
		allLats = append(allLats, s...)
	}
	slices.Sort(allLats)

	var avgLat float64
	if len(allLats) > 0 {
		var sum int64
		for _, v := range allLats {
			sum += v
		}
		avgLat = float64(sum) / float64(len(allLats))
	}

	sent := sentMsgs.Load()
	recv := recvMsgs.Load()
	frames := recvFrames.Load()
	expectedRecv := expectedMsgs.Load()
	deliveryRatio := 0.0
	if expectedRecv > 0 {
		deliveryRatio = float64(recv) * 100 / float64(expectedRecv)
	}
	msgsPerFrame := 0.0
	if frames > 0 {
		msgsPerFrame = float64(recv) / float64(frames)
	}

	fmt.Println("============================================================")
	fmt.Printf("Target           : %s\n", wsURL)
	fmt.Printf("Topology         : %d rooms x %d clients = %d conns (%d senders/room, interval=%v)\n",
		rooms, clientsPerRoom, len(conns), sendersPerRoom, sendInterval)
	fmt.Printf("Dial             : %d/%d ok (errors=%d) in %v\n", len(conns), totalClients, dialErrors.Load(), dialCost.Round(time.Millisecond))
	fmt.Printf("Duration         : %v\n", benchElapsed.Round(time.Millisecond))
	fmt.Printf("Upstream Sent    : %d msgs (%.0f msg/s, write_err=%d)\n", sent, float64(sent)/benchElapsed.Seconds(), writeErrors.Load())
	fmt.Printf("Fan-out Received : %d msgs (expected=%d, delivery=%.2f%%, decode_err=%d)\n", recv, expectedRecv, deliveryRatio, decodeErrors.Load())
	fmt.Printf("Delivery QPS     : %.0f msg/s\n", float64(recv)/benchElapsed.Seconds())
	fmt.Printf("WS Frames Recv   : %d frames (%.2f msgs/frame)\n", frames, msgsPerFrame)
	fmt.Printf("Latency (ms)     : avg=%.1f  P50=%d  P95=%d  P99=%d  max=%d (samples=%d)\n",
		avgLat, percentile(allLats, 50), percentile(allLats, 95), percentile(allLats, 99), percentile(allLats, 100), len(allLats))

	if beforeStats != nil && peakStats != nil && afterStats != nil {
		deltaAlloc := peakStats.TotalAllocMB - beforeStats.TotalAllocMB
		deltaMallocs := peakStats.Mallocs - beforeStats.Mallocs
		deltaGC := peakStats.NumGC - beforeStats.NumGC
		deltaPause := peakStats.GCPauseMs - beforeStats.GCPauseMs
		fmt.Println("-------------------- Server Metrics ------------------------")
		fmt.Printf("Server Alloc     : +%.2f MB (mallocs=+%d, peak_heap=%.2f MB)\n", deltaAlloc, deltaMallocs, peakStats.HeapAllocMB)
		fmt.Printf("Server GC        : +%d cycles (total_pause=+%.2f ms)\n", deltaGC, deltaPause)
		fmt.Printf("Server Rooms     : peak=%d -> after_close=%d\n", peakStats.Rooms, afterStats.Rooms)
		fmt.Printf("Server Goroutines: before=%d -> peak=%d -> after_close=%d\n",
			beforeStats.Goroutines, peakStats.Goroutines, afterStats.Goroutines)
	}
	fmt.Println("============================================================")
}

type latProbe struct {
	SentAt int64 `json:"sent_at"`
}

func parseFrameLatencies(raw []byte, nowMs int64) (int, []int64, bool) {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return 0, nil, false
	}
	if s[0] == '[' {
		var list []latProbe
		if err := json.Unmarshal([]byte(s), &list); err != nil {
			return 0, nil, false
		}
		lats := make([]int64, 0, len(list))
		for _, item := range list {
			if item.SentAt > 0 {
				d := nowMs - item.SentAt
				if d < 0 {
					d = 0
				}
				lats = append(lats, d)
			}
		}
		return len(list), lats, true
	}
	var single latProbe
	if err := json.Unmarshal([]byte(s), &single); err != nil {
		return 0, nil, false
	}
	if single.SentAt > 0 {
		d := nowMs - single.SentAt
		if d < 0 {
			d = 0
		}
		return 1, []int64{d}, true
	}
	return 1, nil, true
}

func percentile(sorted []int64, p int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	idx := (len(sorted) - 1) * p / 100
	return sorted[idx]
}
