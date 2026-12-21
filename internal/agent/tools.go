package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"lingmu/internal/guard"
	"lingmu/internal/repo"
	"lingmu/internal/ws"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	toolExecTimeout   = 2 * time.Second
	maxRoomCtxLimit   = 30
	maxUserHistLimit  = 15
	userHistWindow    = 10 * time.Minute
	maxWarningRunes   = 60
	defaultRoomCD     = 15 * time.Second
	aiWarningColor    = "#6366f1"
	candidateHashKey  = "danmaku:sensitive:candidates"
)

// 以下 6 个最小接口将 Agent 工具与底层 Redis/MySQL 解耦，便于单测注入内存桩

type RoomHistoryReader interface {
	Recent(ctx context.Context, roomID int64, limit int64) ([][]byte, error)
}

type UserHistoryReader interface {
	RecentByUser(ctx context.Context, roomID, userID int64, within time.Duration, limit int) ([]repo.DanmakuRecord, error)
}

type UserMuter interface {
	Mute(ctx context.Context, roomID, userID int64, ttl time.Duration, reason string) error
}

type RoomWarningPublisher interface {
	Publish(ctx context.Context, roomID int64, payload []byte) error
}

type RoomCooldownChecker interface {
	Allow(ctx context.Context, roomID int64) (bool, error)
}

type CandidateWordStore interface {
	AddCandidate(ctx context.Context, word, reason string) error
}

// RedisRoomCooldown 基于 Redis SET NX EX 实现单房间 AI 警示冷却（默认 15s 最多 1 次）
type RedisRoomCooldown struct {
	rdb *redis.Client
	ttl time.Duration
}

func NewRedisRoomCooldown(rdb *redis.Client, ttl time.Duration) *RedisRoomCooldown {
	if ttl <= 0 {
		ttl = defaultRoomCD
	}
	return &RedisRoomCooldown{rdb: rdb, ttl: ttl}
}

func (c *RedisRoomCooldown) Allow(ctx context.Context, roomID int64) (bool, error) {
	if c == nil || c.rdb == nil {
		return true, nil
	}
	key := fmt.Sprintf("danmaku:agent:cd:room:%d", roomID)
	return c.rdb.SetNX(ctx, key, "1", c.ttl).Result()
}

// RedisCandidateStore 将发现的新型变体敏感词写入待人工审核候选池（绝不自动改生产 AC 自动机）
type RedisCandidateStore struct {
	rdb *redis.Client
}

func NewRedisCandidateStore(rdb *redis.Client) *RedisCandidateStore {
	return &RedisCandidateStore{rdb: rdb}
}

func (s *RedisCandidateStore) AddCandidate(ctx context.Context, word, reason string) error {
	if s == nil || s.rdb == nil {
		return errors.New("candidate store redis client is nil")
	}
	return s.rdb.HSet(ctx, candidateHashKey, word, reason).Err()
}

// ToolDeps 汇聚 5 个业务工具的外部依赖
type ToolDeps struct {
	RoomHistory  RoomHistoryReader
	UserHistory  UserHistoryReader
	Muter        UserMuter
	Publisher    RoomWarningPublisher
	RoomCooldown RoomCooldownChecker
	Candidates   CandidateWordStore
}

// ToolOutcome 记录工具执行返回给 LLM 的 JSON 与供引擎记审计的摘要字段
type ToolOutcome struct {
	Output       string
	OK           bool
	Action       string
	TargetUserID int64
	Reason       string
}

// ToolRegistry 注册并安全执行 5 个风控闭环工具
type ToolRegistry struct {
	deps ToolDeps
}

func NewToolRegistry(deps ToolDeps) *ToolRegistry {
	return &ToolRegistry{deps: deps}
}

// Specs 返回提供给 OpenAI Tool Calling 的 5 个工具定义
func (r *ToolRegistry) Specs() []ToolSpec {
	return []ToolSpec{
		toolSpec("get_room_context", "读取指定直播间最近热弹幕上下文（最多 30 条）", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"room_id": map[string]any{"type": "integer"},
				"limit":   map[string]any{"type": "integer", "description": "返回条数，1~30"},
			},
			"required": []string{"room_id"},
		}),
		toolSpec("query_user_history", "查询某用户在直播间近 10 分钟发言记录，用于禁言前交叉核验", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"room_id": map[string]any{"type": "integer"},
				"user_id": map[string]any{"type": "integer"},
				"limit":   map[string]any{"type": "integer", "description": "返回条数，1~15"},
			},
			"required": []string{"room_id", "user_id"},
		}),
		toolSpec("mute_user", "对确认违规用户执行房间级临时禁言（60~600 秒）", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"room_id":      map[string]any{"type": "integer"},
				"user_id":      map[string]any{"type": "integer"},
				"duration_sec": map[string]any{"type": "integer", "description": "禁言秒数，钳制在 60~600"},
				"reason":       map[string]any{"type": "string", "description": "简明违规原因"},
			},
			"required": []string{"room_id", "user_id", "duration_sec", "reason"},
		}),
		toolSpec("send_room_warning", "向直播间发送一条简短 AI 房管文明警示（<=60 字，带冷却）", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"room_id": map[string]any{"type": "integer"},
				"content": map[string]any{"type": "string", "description": "警示文案，不超过 60 字"},
			},
			"required": []string{"room_id", "content"},
		}),
		toolSpec("propose_sensitive_word", "将新型谐音/拆字变体词写入人工候审池（不直接改线上词库）", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"word":   map[string]any{"type": "string"},
				"reason": map[string]any{"type": "string"},
			},
			"required": []string{"word", "reason"},
		}),
	}
}

func toolSpec(name, desc string, params map[string]any) ToolSpec {
	return ToolSpec{
		Type:     "function",
		Function: ToolFunctionSpec{Name: name, Description: desc, Parameters: params},
	}
}

// Execute 绑定单次 2s 超时并按工具名分发执行，任何错误均序列化为 JSON 返给 LLM 而不崩溃
func (r *ToolRegistry) Execute(ctx context.Context, name, rawArgs string) ToolOutcome {
	tctx, cancel := context.WithTimeout(ctx, toolExecTimeout)
	defer cancel()

	switch name {
	case "get_room_context":
		return r.execGetRoomContext(tctx, rawArgs)
	case "query_user_history":
		return r.execQueryUserHistory(tctx, rawArgs)
	case "mute_user":
		return r.execMuteUser(tctx, rawArgs)
	case "send_room_warning":
		return r.execSendRoomWarning(tctx, rawArgs)
	case "propose_sensitive_word":
		return r.execProposeSensitiveWord(tctx, rawArgs)
	default:
		return errOutcome("unknown tool: " + name)
	}
}

func (r *ToolRegistry) execGetRoomContext(ctx context.Context, rawArgs string) ToolOutcome {
	var args struct {
		RoomID int64 `json:"room_id"`
		Limit  int64 `json:"limit"`
	}
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil || args.RoomID <= 0 {
		return errOutcome("invalid room_id")
	}
	if r.deps.RoomHistory == nil {
		return okOutcome(map[string]any{"messages": []any{}})
	}
	if args.Limit <= 0 || args.Limit > maxRoomCtxLimit {
		args.Limit = maxRoomCtxLimit
	}
	raws, err := r.deps.RoomHistory.Recent(ctx, args.RoomID, args.Limit)
	if err != nil {
		return errOutcome(err.Error())
	}
	type brief struct {
		UserID  int64  `json:"user_id"`
		Content string `json:"content"`
	}
	list := make([]brief, 0, len(raws))
	for _, b := range raws {
		var m ws.Message
		if json.Unmarshal(b, &m) == nil && m.UserID > 0 {
			list = append(list, brief{UserID: m.UserID, Content: m.Content})
		}
	}
	return okOutcome(map[string]any{"count": len(list), "messages": list})
}

func (r *ToolRegistry) execQueryUserHistory(ctx context.Context, rawArgs string) ToolOutcome {
	var args struct {
		RoomID int64 `json:"room_id"`
		UserID int64 `json:"user_id"`
		Limit  int   `json:"limit"`
	}
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil || args.RoomID <= 0 || args.UserID <= 0 {
		return errOutcome("invalid room_id or user_id")
	}
	if r.deps.UserHistory == nil {
		return okOutcome(map[string]any{"messages": []any{}, "note": "history repo unavailable"})
	}
	if args.Limit <= 0 || args.Limit > maxUserHistLimit {
		args.Limit = maxUserHistLimit
	}
	rows, err := r.deps.UserHistory.RecentByUser(ctx, args.RoomID, args.UserID, userHistWindow, args.Limit)
	if err != nil {
		return errOutcome(err.Error())
	}
	items := make([]string, 0, len(rows))
	for _, row := range rows {
		items = append(items, row.Content)
	}
	return okOutcome(map[string]any{"user_id": args.UserID, "count": len(items), "messages": items})
}

func (r *ToolRegistry) execMuteUser(ctx context.Context, rawArgs string) ToolOutcome {
	var args struct {
		RoomID      int64  `json:"room_id"`
		UserID      int64  `json:"user_id"`
		DurationSec int    `json:"duration_sec"`
		Reason      string `json:"reason"`
	}
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil || args.RoomID <= 0 {
		return errOutcome("invalid mute arguments")
	}
	if args.UserID <= 0 {
		return errOutcome("refuse to mute system/bot user")
	}
	if r.deps.Muter == nil {
		return errOutcome("mute store unavailable")
	}
	ttl := guard.ClampMuteTTL(time.Duration(args.DurationSec) * time.Second)
	reason := strings.TrimSpace(args.Reason)
	if reason == "" {
		reason = guard.DefaultMuteReason
	}
	if err := r.deps.Muter.Mute(ctx, args.RoomID, args.UserID, ttl, reason); err != nil {
		return errOutcome(err.Error())
	}
	out := okOutcome(map[string]any{"muted": true, "user_id": args.UserID, "duration_sec": int(ttl.Seconds())})
	out.Action = repo.AuditActionMuteUser
	out.TargetUserID = args.UserID
	out.Reason = reason
	return out
}

func (r *ToolRegistry) execSendRoomWarning(ctx context.Context, rawArgs string) ToolOutcome {
	var args struct {
		RoomID  int64  `json:"room_id"`
		Content string `json:"content"`
	}
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil || args.RoomID <= 0 {
		return errOutcome("invalid warning arguments")
	}
	content := truncateToolRunes(strings.TrimSpace(args.Content), maxWarningRunes)
	if content == "" {
		return errOutcome("warning content is empty")
	}
	if r.deps.Publisher == nil {
		return errOutcome("pubsub publisher unavailable")
	}
	if r.deps.RoomCooldown != nil {
		allowed, err := r.deps.RoomCooldown.Allow(ctx, args.RoomID)
		if err == nil && !allowed {
			return errOutcome("room warning cooldown active")
		}
	}

	msgID := uuid.NewString()
	if id, err := uuid.NewV7(); err == nil {
		msgID = id.String()
	}
	payload, err := json.Marshal(ws.Message{
		MsgID:     msgID,
		RoomID:    args.RoomID,
		UserID:    ws.BotUserID,
		MsgType:   ws.MsgTypeAI,
		Content:   content,
		Color:     aiWarningColor,
		CreatedAt: time.Now().UnixMilli(),
	})
	if err != nil {
		return errOutcome(err.Error())
	}
	if err := r.deps.Publisher.Publish(ctx, args.RoomID, payload); err != nil {
		return errOutcome(err.Error())
	}
	out := okOutcome(map[string]any{"sent": true, "content": content})
	out.Action = repo.AuditActionWarnRoom
	out.Reason = content
	return out
}

func (r *ToolRegistry) execProposeSensitiveWord(ctx context.Context, rawArgs string) ToolOutcome {
	var args struct {
		Word   string `json:"word"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
		return errOutcome("invalid word arguments")
	}
	word := strings.TrimSpace(args.Word)
	if word == "" {
		return errOutcome("word is required")
	}
	if r.deps.Candidates == nil {
		return errOutcome("candidate store unavailable")
	}
	reason := strings.TrimSpace(args.Reason)
	if err := r.deps.Candidates.AddCandidate(ctx, word, reason); err != nil {
		return errOutcome(err.Error())
	}
	out := okOutcome(map[string]any{"proposed": true, "word": word})
	out.Action = repo.AuditActionProposeWord
	out.Reason = fmt.Sprintf("candidate=%s %s", word, reason)
	return out
}

func okOutcome(v map[string]any) ToolOutcome {
	v["ok"] = true
	b, _ := json.Marshal(v)
	return ToolOutcome{Output: string(b), OK: true}
}

func errOutcome(msg string) ToolOutcome {
	b, _ := json.Marshal(map[string]any{"ok": false, "error": msg})
	return ToolOutcome{Output: string(b), OK: false}
}

func truncateToolRunes(s string, max int) string {
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	return string(runes[:max])
}
