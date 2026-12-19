package repo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
)

const (
	AuditActionMuteUser    = "mute_user"
	AuditActionWarnRoom    = "warn_room"
	AuditActionProposeWord = "propose_word"
	AuditActionPass        = "pass"

	maxAuditReasonRunes = 512
)

// AgentAuditLog 对应 MySQL 审计表 agent_audit_logs，
// 完整记录异步风控 Agent 每一轮推理的判定结果、依据、样本、步数、Token 成本与耗时，确保所有处置可回溯。
type AgentAuditLog struct {
	ID               int64     `gorm:"primaryKey;autoIncrement"`
	RoomID           int64     `gorm:"not null;index:idx_audit_room_time,priority:1"`
	TargetUserID     int64     `gorm:"not null;default:0;index:idx_audit_user"`
	Action           string    `gorm:"type:varchar(32);not null"`
	Reason           string    `gorm:"type:varchar(512);not null"`
	Evidence         string    `gorm:"type:text"`
	ToolCalls        int       `gorm:"not null;default:0"`
	PromptTokens     int       `gorm:"not null;default:0"`
	CompletionTokens int       `gorm:"not null;default:0"`
	LatencyMs        int       `gorm:"not null;default:0"`
	CreatedAt        time.Time `gorm:"type:datetime(3);not null;index:idx_audit_room_time,priority:2,sort:desc"`
}

// TableName 指定 GORM 映射的底层 MySQL 表名
func (AgentAuditLog) TableName() string {
	return "agent_audit_logs"
}

// AuditRepo 封装 Agent 审计日志表的写入与按房间查询
type AuditRepo struct {
	db *gorm.DB
}

// NewAuditRepo 初始化审计仓储并自动迁移 agent_audit_logs 表结构与索引
func NewAuditRepo(db *gorm.DB) (*AuditRepo, error) {
	if db == nil {
		return nil, errors.New("audit repo db is nil")
	}
	if err := db.AutoMigrate(&AgentAuditLog{}); err != nil {
		return nil, fmt.Errorf("auto migrate agent_audit_logs: %w", err)
	}
	return &AuditRepo{db: db}, nil
}

// Create 写入单条 Agent 审计记录（自动补全 CreatedAt 并按 512 字符上限安全截断 Reason）
func (r *AuditRepo) Create(ctx context.Context, entry *AgentAuditLog) error {
	if r == nil || r.db == nil {
		return errors.New("audit repo db is nil")
	}
	if entry == nil {
		return errors.New("audit log entry is nil")
	}
	entry.Action = strings.TrimSpace(entry.Action)
	if entry.Action == "" {
		return errors.New("audit log action is required")
	}
	entry.Reason = truncateRunes(strings.TrimSpace(entry.Reason), maxAuditReasonRunes)
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now()
	}
	return r.db.WithContext(ctx).Create(entry).Error
}

// RecentByRoom 查询指定房间最近 limit 条 Agent 审计日志（按时间倒序）
func (r *AuditRepo) RecentByRoom(ctx context.Context, roomID int64, limit int) ([]AgentAuditLog, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("audit repo db is nil")
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	var rows []AgentAuditLog
	err := r.db.WithContext(ctx).
		Where("room_id = ?", roomID).
		Order("created_at DESC, id DESC").
		Limit(limit).
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func truncateRunes(s string, max int) string {
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	return string(runes[:max])
}
