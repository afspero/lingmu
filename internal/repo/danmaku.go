package repo

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"lingmu/internal/ws"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// DanmakuRecord 对应 MySQL 持久化表 danmaku_messages
// 索引设计：
//   - PRIMARY KEY (id)：自增 BIGINT 聚簇主键，保证 InnoDB B+ 树顺序追加不发生页分裂
//   - UNIQUE KEY uk_msg_id (msg_id)：配合 INSERT IGNORE 实现 Kafka 消费端幂等去重
//   - INDEX idx_room_created (room_id, created_at DESC)：支撑进房回源历史弹幕与直播回放查询
type DanmakuRecord struct {
	ID        int64     `gorm:"primaryKey;autoIncrement"`
	MsgID     string    `gorm:"type:varchar(64);not null;uniqueIndex:uk_msg_id"`
	RoomID    int64     `gorm:"not null;index:idx_room_created,priority:1"`
	UserID    int64     `gorm:"not null"`
	Content   string    `gorm:"type:varchar(1024);not null"`
	Color     string    `gorm:"type:varchar(32);not null;default:'#ffffff'"`
	SentAt    int64     `gorm:"not null;default:0"`
	CreatedAt time.Time `gorm:"type:datetime(3);not null;index:idx_room_created,priority:2,sort:desc"`
}

// TableName 指定 GORM 映射的底层 MySQL 表名
func (DanmakuRecord) TableName() string {
	return "danmaku_messages"
}

// RecordFromMessage 将实时弹幕协议对象转为数据库持久化记录
func RecordFromMessage(msg ws.Message) DanmakuRecord {
	createdAt := time.Now()
	if msg.CreatedAt > 0 {
		createdAt = time.UnixMilli(msg.CreatedAt)
	}
	color := msg.Color
	if color == "" {
		color = "#ffffff"
	}
	return DanmakuRecord{
		MsgID:     msg.MsgID,
		RoomID:    msg.RoomID,
		UserID:    msg.UserID,
		Content:   msg.Content,
		Color:     color,
		SentAt:    msg.SentAt,
		CreatedAt: createdAt,
	}
}

// RecordToMessage 将数据库持久化记录还原为对外弹幕协议对象
func RecordToMessage(rec DanmakuRecord) ws.Message {
	return ws.Message{
		MsgID:     rec.MsgID,
		RoomID:    rec.RoomID,
		UserID:    rec.UserID,
		Content:   rec.Content,
		Color:     rec.Color,
		SentAt:    rec.SentAt,
		CreatedAt: rec.CreatedAt.UnixMilli(),
	}
}

// DanmakuRepo 封装弹幕表的批量幂等写入与历史回源查询
type DanmakuRepo struct {
	db *gorm.DB
}

// NewDanmakuRepo 初始化仓储并自动迁移表结构与索引
func NewDanmakuRepo(db *gorm.DB) (*DanmakuRepo, error) {
	if err := db.AutoMigrate(&DanmakuRecord{}); err != nil {
		return nil, fmt.Errorf("auto migrate danmaku_messages: %w", err)
	}
	return &DanmakuRepo{db: db}, nil
}

// BatchInsertIgnore 批量幂等写入弹幕：
// 在 MySQL 下，GORM 的 OnConflict{DoNothing: true} 会生成单条批量 INSERT IGNORE SQL；
// 当 Kafka 重试或崩溃重放带来重复 msg_id 时，冲突行自动静默忽略，其余新行正常落盘。
func (r *DanmakuRepo) BatchInsertIgnore(ctx context.Context, records []DanmakuRecord) (int64, error) {
	if len(records) == 0 {
		return 0, nil
	}
	tx := r.db.WithContext(ctx).
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "msg_id"}},
			DoNothing: true,
		}).
		Create(&records)
	return tx.RowsAffected, tx.Error
}

// Recent 查询指定房间最近 limit 条历史弹幕（按时间正序返回 JSON 字节，供 Redis 未命中时回源）
func (r *DanmakuRepo) Recent(ctx context.Context, roomID int64, limit int64) ([][]byte, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	var rows []DanmakuRecord
	err := r.db.WithContext(ctx).
		Where("room_id = ?", roomID).
		Order("created_at DESC, id DESC").
		Limit(int(limit)).
		Find(&rows).Error
	if err != nil {
		return nil, err
	}

	// 数据库按时间倒序取出最近 N 条，这里反转为时间正序（旧 -> 新）与 Redis HistoryStore 保持一致
	res := make([][]byte, 0, len(rows))
	for i := len(rows) - 1; i >= 0; i-- {
		payload, err := json.Marshal(RecordToMessage(rows[i]))
		if err != nil {
			return nil, err
		}
		res = append(res, payload)
	}
	return res, nil
}

// RecentByUser 查询指定房间内某用户在最近 within 时间窗口内的最近 limit 条弹幕（按时间正序返回），
// 供异步风控 Agent 核验用户是否惯犯刷屏或存在上下文恶意引流（利用 idx_room_created 索引范围扫描）
func (r *DanmakuRepo) RecentByUser(ctx context.Context, roomID, userID int64, within time.Duration, limit int) ([]DanmakuRecord, error) {
	if within <= 0 {
		within = 10 * time.Minute
	}
	if limit <= 0 {
		limit = 15
	}
	if limit > 50 {
		limit = 50
	}

	since := time.Now().Add(-within)
	var rows []DanmakuRecord
	err := r.db.WithContext(ctx).
		Where("room_id = ? AND user_id = ? AND created_at >= ?", roomID, userID, since).
		Order("created_at DESC, id DESC").
		Limit(limit).
		Find(&rows).Error
	if err != nil {
		return nil, err
	}

	// 反转为时间正序（旧 -> 新），便于 Agent 按发言顺序阅读上下文
	for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
		rows[i], rows[j] = rows[j], rows[i]
	}
	return rows, nil
}
