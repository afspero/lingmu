package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lingmu/internal/guard"
	"lingmu/internal/repo"
	"lingmu/internal/ws"
)

type fakeChatModel struct {
	mu    sync.Mutex
	steps []func(ctx context.Context, req ChatRequest) (ChatResponse, error)
	calls int
}

func (f *fakeChatModel) Chat(ctx context.Context, req ChatRequest) (ChatResponse, error) {
	f.mu.Lock()
	idx := f.calls
	f.calls++
	var fn func(context.Context, ChatRequest) (ChatResponse, error)
	if idx < len(f.steps) {
		fn = f.steps[idx]
	} else if len(f.steps) > 0 {
		fn = f.steps[len(f.steps)-1]
	}
	f.mu.Unlock()
	if fn == nil {
		return ChatResponse{Content: "pass"}, nil
	}
	return fn(ctx, req)
}

type fakeToolEnv struct {
	mu           sync.Mutex
	userHistory  []repo.DanmakuRecord
	muted        map[int64]time.Duration
	mutedReasons map[int64]string
	published    []ws.Message
	candidates   map[string]string
	audits       []repo.AgentAuditLog
	cdAllowed    bool
}

func newFakeToolEnv() *fakeToolEnv {
	return &fakeToolEnv{
		muted:        make(map[int64]time.Duration),
		mutedReasons: make(map[int64]string),
		candidates:   make(map[string]string),
		cdAllowed:    true,
	}
}

func (e *fakeToolEnv) Recent(context.Context, int64, int64) ([][]byte, error) { return nil, nil }
func (e *fakeToolEnv) RecentByUser(context.Context, int64, int64, time.Duration, int) ([]repo.DanmakuRecord, error) {
	return e.userHistory, nil
}
func (e *fakeToolEnv) Mute(_ context.Context, _, userID int64, ttl time.Duration, reason string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.muted[userID] = ttl
	e.mutedReasons[userID] = reason
	return nil
}
func (e *fakeToolEnv) Publish(_ context.Context, _ int64, payload []byte) error {
	var msg ws.Message
	if err := json.Unmarshal(payload, &msg); err != nil {
		return err
	}
	e.mu.Lock()
	e.published = append(e.published, msg)
	e.mu.Unlock()
	return nil
}
func (e *fakeToolEnv) Allow(context.Context, int64) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ok := e.cdAllowed
	e.cdAllowed = false // 模拟冷却触发：第二次调用拒绝
	return ok, nil
}
func (e *fakeToolEnv) AddCandidate(_ context.Context, word, reason string) error {
	e.mu.Lock()
	e.candidates[word] = reason
	e.mu.Unlock()
	return nil
}
func (e *fakeToolEnv) Create(_ context.Context, entry *repo.AgentAuditLog) error {
	e.mu.Lock()
	e.audits = append(e.audits, *entry)
	e.mu.Unlock()
	return nil
}

func TestReActEnginePassNoToolCalls(t *testing.T) {
	env := newFakeToolEnv()
	model := &fakeChatModel{
		steps: []func(context.Context, ChatRequest) (ChatResponse, error){
			func(_ context.Context, _ ChatRequest) (ChatResponse, error) {
				return ChatResponse{
					Content: "无违规，放行",
					Usage:   TokenUsage{PromptTokens: 120, CompletionTokens: 12},
				}, nil
			},
		},
	}
	engine := NewReActEngine(model, NewToolRegistry(ToolDeps{}), env, EngineConfig{})

	res, err := engine.HandleBatch(context.Background(), ModerationBatch{
		RoomID:   1001,
		RawCount: 10,
		Items:    []CompressedItem{{Content: "这波操作太秀了", Count: 1, SampleUsers: []int64{101}}},
	})
	if err != nil {
		t.Fatalf("HandleBatch failed: %v", err)
	}
	if res.PromptTokens != 120 || res.CompletionTokens != 12 {
		t.Fatalf("unexpected usage: %+v", res)
	}
	if len(env.audits) != 1 || env.audits[0].Action != repo.AuditActionPass || env.audits[0].ToolCalls != 0 {
		t.Fatalf("expected single pass audit with 0 tool calls, got %+v", env.audits)
	}
}

func TestReActEngineViolationFullClosedLoop(t *testing.T) {
	env := newFakeToolEnv()
	env.userHistory = []repo.DanmakuRecord{
		{RoomID: 1001, UserID: 999, Content: "加v信领免费福利"},
		{RoomID: 1001, UserID: 999, Content: "扣裙 887766 返现"},
	}

	model := &fakeChatModel{
		steps: []func(context.Context, ChatRequest) (ChatResponse, error){
			// 第 1 步：先查用户历史核验
			func(_ context.Context, _ ChatRequest) (ChatResponse, error) {
				return ChatResponse{
					ToolCalls: []ToolCall{{
						ID: "call_1", Type: "function",
						Function: ToolCallFunction{
							Name:      "query_user_history",
							Arguments: `{"room_id":1001,"user_id":999,"limit":10}`,
						},
					}},
					Usage: TokenUsage{PromptTokens: 200, CompletionTokens: 30},
				}, nil
			},
			// 第 2 步：确认违规后执行禁言 + 全房警示 + 候审词提报
			func(_ context.Context, req ChatRequest) (ChatResponse, error) {
				last := req.Messages[len(req.Messages)-1]
				if last.Role != "tool" || !strings.Contains(last.Content, "扣裙 887766") {
					t.Fatalf("expected tool history message fed back to LLM, got %+v", last)
				}
				return ChatResponse{
					ToolCalls: []ToolCall{
						{
							ID: "call_2", Type: "function",
							Function: ToolCallFunction{
								Name:      "mute_user",
								Arguments: `{"room_id":1001,"user_id":999,"duration_sec":300,"reason":"拆字引流广告"}`,
							},
						},
						{
							ID: "call_3", Type: "function",
							Function: ToolCallFunction{
								Name:      "send_room_warning",
								Arguments: `{"room_id":1001,"content":"请勿发送广告引流信息，违规将被临时禁言"}`,
							},
						},
						{
							ID: "call_4", Type: "function",
							Function: ToolCallFunction{
								Name:      "propose_sensitive_word",
								Arguments: `{"word":"扣裙","reason":"谐音引流变体"}`,
							},
						},
					},
					Usage: TokenUsage{PromptTokens: 300, CompletionTokens: 70},
				}, nil
			},
			// 第 3 步：收尾总结
			func(_ context.Context, _ ChatRequest) (ChatResponse, error) {
				return ChatResponse{
					Content: "已核验历史并禁言用户 999，已发全房警示并提报候审词",
					Usage:   TokenUsage{PromptTokens: 350, CompletionTokens: 25},
				}, nil
			},
		},
	}

	tools := NewToolRegistry(ToolDeps{
		RoomHistory:  env,
		UserHistory:  env,
		Muter:        env,
		Publisher:    env,
		RoomCooldown: env,
		Candidates:   env,
	})
	engine := NewReActEngine(model, tools, env, EngineConfig{MaxSteps: 3})

	res, err := engine.HandleBatch(context.Background(), ModerationBatch{
		RoomID:   1001,
		RawCount: 50,
		Items:    []CompressedItem{{Content: "扣裙 887766 返现", Count: 3, SampleUsers: []int64{999}}},
	})
	if err != nil {
		t.Fatalf("HandleBatch failed: %v", err)
	}
	if res.PromptTokens != 850 || res.CompletionTokens != 125 {
		t.Fatalf("unexpected total tokens: %+v", res)
	}
	if env.muted[999] != 300*time.Second || env.mutedReasons[999] != "拆字引流广告" {
		t.Fatalf("expected user 999 muted 300s, got ttl=%v reason=%q", env.muted[999], env.mutedReasons[999])
	}
	if len(env.published) != 1 || env.published[0].UserID != ws.BotUserID || env.published[0].MsgType != ws.MsgTypeAI {
		t.Fatalf("expected 1 AI warning via pubsub, got %+v", env.published)
	}
	if env.candidates["扣裙"] != "谐音引流变体" {
		t.Fatalf("expected candidate word recorded, got %+v", env.candidates)
	}
	if len(env.audits) != 1 || env.audits[0].Action != repo.AuditActionMuteUser || env.audits[0].TargetUserID != 999 || env.audits[0].ToolCalls != 4 {
		t.Fatalf("unexpected audit log: %+v", env.audits)
	}
}

func TestReActEngineCircuitBreakerAndTimeout(t *testing.T) {
	env := newFakeToolEnv()
	// 1. 无限工具调用循环应在 MaxSteps=3 熔断退出
	loopModel := &fakeChatModel{
		steps: []func(context.Context, ChatRequest) (ChatResponse, error){
			func(_ context.Context, _ ChatRequest) (ChatResponse, error) {
				return ChatResponse{
					ToolCalls: []ToolCall{{
						ID: "loop", Type: "function",
						Function: ToolCallFunction{Name: "get_room_context", Arguments: `{"room_id":1001,"limit":5}`},
					}},
				}, nil
			},
		},
	}
	engine := NewReActEngine(loopModel, NewToolRegistry(ToolDeps{RoomHistory: env}), env, EngineConfig{MaxSteps: 3})
	if _, err := engine.HandleBatch(context.Background(), ModerationBatch{RoomID: 1001, RawCount: 1}); err != nil {
		t.Fatalf("circuit-breaker should exit cleanly without error, got %v", err)
	}
	if loopModel.calls != 3 {
		t.Fatalf("expected exactly 3 LLM calls before circuit break, got %d", loopModel.calls)
	}

	// 2. LLM 超时应返回 error，不 panic、不阻塞
	slowModel := &fakeChatModel{
		steps: []func(context.Context, ChatRequest) (ChatResponse, error){
			func(ctx context.Context, _ ChatRequest) (ChatResponse, error) {
				<-ctx.Done()
				return ChatResponse{}, ctx.Err()
			},
		},
	}
	timeoutEngine := NewReActEngine(slowModel, NewToolRegistry(ToolDeps{}), env, EngineConfig{RunTimeout: 60 * time.Millisecond})
	_, err := timeoutEngine.HandleBatch(context.Background(), ModerationBatch{RoomID: 1001, RawCount: 1})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func TestToolGuardsCooldownAndMuteProtection(t *testing.T) {
	env := newFakeToolEnv()
	reg := NewToolRegistry(ToolDeps{Muter: env, Publisher: env, RoomCooldown: env})
	ctx := context.Background()

	// 禁止禁言 user_id <= 0
	if out := reg.Execute(ctx, "mute_user", `{"room_id":1001,"user_id":-1,"duration_sec":120,"reason":"test"}`); out.OK {
		t.Fatalf("expected refusal to mute bot user_id=-1")
	}
	// 超长禁言时长自动钳制到 600s
	if out := reg.Execute(ctx, "mute_user", `{"room_id":1001,"user_id":55,"duration_sec":99999,"reason":"刷屏"}`); !out.OK {
		t.Fatalf("expected mute ok, got %+v", out)
	}
	if env.muted[55] != guard.MaxMuteTTL {
		t.Fatalf("expected clamped TTL=%v, got %v", guard.MaxMuteTTL, env.muted[55])
	}

	// 警示超 60 字自动截断，且第二次触发冷却拦截
	longWarn := strings.Repeat("警", 80)
	if out := reg.Execute(ctx, "send_room_warning", `{"room_id":1001,"content":"`+longWarn+`"}`); !out.OK {
		t.Fatalf("expected first warning ok, got %+v", out)
	}
	if len([]rune(env.published[0].Content)) != maxWarningRunes {
		t.Fatalf("expected warning truncated to %d runes, got %d", maxWarningRunes, len([]rune(env.published[0].Content)))
	}
	if out := reg.Execute(ctx, "send_room_warning", `{"room_id":1001,"content":"再次提醒"}`); out.OK {
		t.Fatalf("expected second warning blocked by room cooldown")
	}
}

func TestOpenAICompatClientRetryAndToolParse(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sk-test" {
			http.Error(w, "missing auth", http.StatusUnauthorized)
			return
		}
		if attempts.Add(1) == 1 {
			http.Error(w, "upstream busy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"choices":[{"message":{"role":"assistant","content":"","tool_calls":[{"id":"tc1","type":"function","function":{"name":"mute_user","arguments":"{\"room_id\":1001}"}}]}}],
			"usage":{"prompt_tokens":42,"completion_tokens":18}
		}`))
	}))
	defer srv.Close()

	client, err := NewOpenAICompatClient(LLMConfig{
		BaseURL:     srv.URL,
		APIKey:      "sk-test",
		Model:       "test-model",
		HTTPTimeout: 2 * time.Second,
		MaxRetries:  2,
	})
	if err != nil {
		t.Fatalf("NewOpenAICompatClient failed: %v", err)
	}

	resp, err := client.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
	})
	if err != nil {
		t.Fatalf("Chat failed after retry: %v", err)
	}
	if attempts.Load() != 2 || len(resp.ToolCalls) != 1 || resp.ToolCalls[0].Function.Name != "mute_user" || resp.Usage.PromptTokens != 42 {
		t.Fatalf("unexpected retry/parse result: attempts=%d resp=%+v", attempts.Load(), resp)
	}
}

func TestStorm10KCompressionAndFaultResilience(t *testing.T) {
	agg := NewRoomAggregator(AggregatorConfig{MaxBatchSize: 50, Window: 15 * time.Second})
	var rawBytes int
	var compBytes atomic.Int64
	disp := NewDispatcher(DispatcherConfig{QueueSize: 256, WorkerNum: 4}, BatchHandlerFunc(func(_ context.Context, b ModerationBatch) (HandleResult, error) {
		data, _ := json.Marshal(b.Items)
		compBytes.Add(int64(len(data)))
		return HandleResult{}, nil
	}))
	disp.Start(context.Background())

	spam := []string{"666", "666666", "哈哈哈", "2333", "🔥🔥🔥", "yyds"}
	normalOrRisk := []string{"这波操作太秀了", "主播讲得真清楚", "加v信领福利123456", "扣裙 887766 免费进"}

	const total = 10000
	for i := 0; i < total; i++ {
		var content string
		if i%10 == 0 {
			content = normalOrRisk[(i/10)%len(normalOrRisk)]
		} else {
			content = spam[i%len(spam)]
		}
		rawBytes += len(content)
		msg := ws.Message{RoomID: int64(1001 + i%5), UserID: int64(100 + i%200), Content: content}
		if b, sk := agg.Add(msg); b != nil {
			disp.Submit(*b)
		} else if sk > 0 {
			disp.RecordSkipped(1, sk)
		}
	}
	batches, skB, skR := agg.FlushAll()
	disp.RecordSkipped(skB, skR)
	for _, b := range batches {
		disp.Submit(b)
	}
	if err := disp.Close(3 * time.Second); err != nil {
		t.Fatalf("close dispatcher: %v", err)
	}

	st := disp.Stats()
	itemRatio := (1.0 - float64(st.BatchesCompressedMsgs)/float64(total)) * 100
	t.Logf("10K storm: raw_msgs=%d compressed_items=%d item_reduction=%.2f%% raw_bytes=%d comp_json_bytes=%d batches=%d skipped=%d dropped=%d",
		total, st.BatchesCompressedMsgs, itemRatio, rawBytes, compBytes.Load(), st.BatchesReceived, st.BatchesSkipped, st.BatchesDropped)
	if itemRatio < 80.0 {
		t.Fatalf("expected item reduction >= 80%%, got %.2f%%", itemRatio)
	}
}

func TestHotReloadLLMConfigAndEngineToggle(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sk-1234567890abcd" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"OK"}}],"usage":{"prompt_tokens":5,"completion_tokens":2}}`))
	}))
	defer srv.Close()

	client, err := NewOpenAICompatClient(LLMConfig{BaseURL: "https://api.deepseek.com/v1", Model: "deepseek-chat"})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if err := client.UpdateConfig(srv.URL, "custom-model", "sk-1234567890abcd", false); err != nil {
		t.Fatalf("update config: %v", err)
	}
	view := client.ConfigView()
	if !view.HasAPIKey || view.APIKeyMasked != "sk-1****abcd" || view.Model != "custom-model" {
		t.Fatalf("unexpected masked view: %+v", view)
	}
	// 空 Key 更新不覆盖原密钥
	if err := client.UpdateConfig(srv.URL, "custom-model-2", "", false); err != nil {
		t.Fatalf("update without key: %v", err)
	}
	reply, err := client.TestConnection(context.Background(), "", "", "")
	if err != nil || reply != "OK" {
		t.Fatalf("TestConnection expected OK, got reply=%q err=%v", reply, err)
	}

	// Engine 暂停时不调用模型
	called := false
	eng := NewReActEngine(&fakeChatModel{
		steps: []func(context.Context, ChatRequest) (ChatResponse, error){
			func(context.Context, ChatRequest) (ChatResponse, error) {
				called = true
				return ChatResponse{Content: "pass"}, nil
			},
		},
	}, NewToolRegistry(ToolDeps{}), nil, EngineConfig{})
	eng.SetEnabled(false)
	if _, err := eng.HandleBatch(context.Background(), ModerationBatch{RoomID: 1001, RawCount: 1}); err != nil {
		t.Fatalf("disabled engine should return nil, got %v", err)
	}
	if called {
		t.Fatalf("expected LLM not to be called when engine is disabled")
	}
}
