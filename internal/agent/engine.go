package agent

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"lingmu/internal/repo"
)

const (
	DefaultMaxSteps       = 3
	DefaultRunTimeout     = 20 * time.Second
	DefaultMaxMutesBatch  = 3
	auditWriteTimeout     = 2 * time.Second
)

// AuditWriter 抽象审计日志落盘（生产由 *repo.AuditRepo 实现）
type AuditWriter interface {
	Create(ctx context.Context, entry *repo.AgentAuditLog) error
}

type EngineConfig struct {
	MaxSteps       int
	RunTimeout     time.Duration
	MaxMutesBatch  int
}

// ReActEngine 实现纯 Go ReAct Tool-Calling 循环，并满足 Dispatcher 的 BatchHandler 接口
type ReActEngine struct {
	model   ChatModel
	tools   *ToolRegistry
	audit   AuditWriter
	cfg     EngineConfig
	enabled atomic.Bool
}

func NewReActEngine(model ChatModel, tools *ToolRegistry, audit AuditWriter, cfg EngineConfig) *ReActEngine {
	if cfg.MaxSteps <= 0 {
		cfg.MaxSteps = DefaultMaxSteps
	}
	if cfg.RunTimeout <= 0 {
		cfg.RunTimeout = DefaultRunTimeout
	}
	if cfg.MaxMutesBatch <= 0 {
		cfg.MaxMutesBatch = DefaultMaxMutesBatch
	}
	e := &ReActEngine{model: model, tools: tools, audit: audit, cfg: cfg}
	e.enabled.Store(true)
	return e
}

// SetEnabled 支持运行期通过管理接口动态开启或暂停 AI 房管审核
func (e *ReActEngine) SetEnabled(v bool) { e.enabled.Store(v) }

// IsEnabled 返回当前 AI 房管审核开关状态
func (e *ReActEngine) IsEnabled() bool { return e.enabled.Load() }

// HandleBatch 对单个房间批次执行最多 MaxSteps 步的 ReAct 推理与工具调用，结束统一写入审计日志
func (e *ReActEngine) HandleBatch(ctx context.Context, batch ModerationBatch) (HandleResult, error) {
	if !e.IsEnabled() {
		return HandleResult{}, nil
	}
	if e.model == nil {
		return HandleResult{}, errors.New("react engine chat model is nil")
	}

	start := time.Now()
	runCtx, cancel := context.WithTimeout(ctx, e.cfg.RunTimeout)
	defer cancel()

	messages := []ChatMessage{
		{Role: "system", Content: SystemPrompt},
		{Role: "user", Content: BuildBatchUserPrompt(batch)},
	}
	var toolSpecs []ToolSpec
	if e.tools != nil {
		toolSpecs = e.tools.Specs()
	}

	var (
		res          HandleResult
		action       = repo.AuditActionPass
		targetUserID int64
		reason       string
		toolCalls    int
		mutesUsed    int
		stepLimitHit bool
	)

	for step := 0; step < e.cfg.MaxSteps; step++ {
		resp, err := e.model.Chat(runCtx, ChatRequest{Messages: messages, Tools: toolSpecs})
		if err != nil {
			return res, err
		}
		res.PromptTokens += uint64(resp.Usage.PromptTokens)
		res.CompletionTokens += uint64(resp.Usage.CompletionTokens)

		if len(resp.ToolCalls) == 0 {
			if reason == "" {
				reason = strings.TrimSpace(resp.Content)
			}
			break
		}

		// 若已到最后一步仍试图调用工具，触发步数熔断
		if step == e.cfg.MaxSteps-1 {
			stepLimitHit = true
			log.Printf("agent react max steps (%d) reached for room %d, circuit-breaking", e.cfg.MaxSteps, batch.RoomID)
			break
		}

		messages = append(messages, ChatMessage{
			Role:      "assistant",
			Content:   resp.Content,
			ToolCalls: resp.ToolCalls,
		})

		for _, tc := range resp.ToolCalls {
			toolCalls++
			var outcome ToolOutcome
			if tc.Function.Name == "mute_user" && mutesUsed >= e.cfg.MaxMutesBatch {
				outcome = errOutcome("max mutes per batch limit reached")
			} else if e.tools != nil {
				outcome = e.tools.Execute(runCtx, tc.Function.Name, tc.Function.Arguments)
			} else {
				outcome = errOutcome("tool registry unavailable")
			}

			if outcome.OK && outcome.Action != "" {
				if outcome.Action == repo.AuditActionMuteUser {
					mutesUsed++
					action = repo.AuditActionMuteUser
					targetUserID = outcome.TargetUserID
					reason = outcome.Reason
				} else if action == repo.AuditActionPass {
					action = outcome.Action
					reason = outcome.Reason
				}
			}

			messages = append(messages, ChatMessage{
				Role:       "tool",
				ToolCallID: tc.ID,
				Content:    outcome.Output,
			})
		}
	}

	if reason == "" {
		if stepLimitHit {
			reason = "max react steps reached"
		} else {
			reason = "normal batch pass"
		}
	}

	e.writeAudit(batch, action, targetUserID, reason, toolCalls, res, time.Since(start))
	return res, nil
}

func (e *ReActEngine) writeAudit(
	batch ModerationBatch,
	action string,
	targetUserID int64,
	reason string,
	toolCalls int,
	usage HandleResult,
	latency time.Duration,
) {
	if e.audit == nil {
		return
	}
	evidence, _ := json.Marshal(batch.Items)
	actx, cancel := context.WithTimeout(context.Background(), auditWriteTimeout)
	defer cancel()

	entry := &repo.AgentAuditLog{
		RoomID:           batch.RoomID,
		TargetUserID:     targetUserID,
		Action:           action,
		Reason:           reason,
		Evidence:         string(evidence),
		ToolCalls:        toolCalls,
		PromptTokens:     int(usage.PromptTokens),
		CompletionTokens: int(usage.CompletionTokens),
		LatencyMs:        int(latency.Milliseconds()),
		CreatedAt:        time.Now(),
	}
	if err := e.audit.Create(actx, entry); err != nil {
		log.Printf("agent write audit log failed (room=%d): %v", batch.RoomID, err)
	}
}
