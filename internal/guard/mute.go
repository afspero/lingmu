package guard

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// MinMuteTTL 单次临时禁言最短时长（60 秒）
	MinMuteTTL = 60 * time.Second
	// MaxMuteTTL 单次临时禁言最长时长（600 秒，硬封顶防止 AI 幻觉造成长时间误封）
	MaxMuteTTL = 600 * time.Second
	// DefaultMuteReason 未提供原因时的默认禁言文案
	DefaultMuteReason = "违反直播间发言规范"
)

// MuteStore 基于 Redis String + TTL 实现房间级用户临时禁言存储与 O(1) 校验
// Key 格式：danmaku:mute:{room_id}:{user_id}，Value 为禁言原因
type MuteStore struct {
	rdb    *redis.Client
	minTTL time.Duration
	maxTTL time.Duration
}

// NewMuteStore 创建禁言存储（默认将禁言时长硬钳制在 [60s, 600s]）
func NewMuteStore(rdb *redis.Client) *MuteStore {
	return &MuteStore{
		rdb:    rdb,
		minTTL: MinMuteTTL,
		maxTTL: MaxMuteTTL,
	}
}

// MuteKey 生成房间级用户禁言 Redis Key
func MuteKey(roomID, userID int64) string {
	return fmt.Sprintf("danmaku:mute:%d:%d", roomID, userID)
}

// ClampMuteTTL 将禁言时长钳制在 [MinMuteTTL, MaxMuteTTL] 区间内
func ClampMuteTTL(ttl time.Duration) time.Duration {
	if ttl < MinMuteTTL {
		return MinMuteTTL
	}
	if ttl > MaxMuteTTL {
		return MaxMuteTTL
	}
	return ttl
}

func (s *MuteStore) clampTTL(ttl time.Duration) time.Duration {
	minTTL := s.minTTL
	maxTTL := s.maxTTL
	if minTTL <= 0 {
		minTTL = MinMuteTTL
	}
	if maxTTL <= 0 {
		maxTTL = MaxMuteTTL
	}
	if ttl < minTTL {
		return minTTL
	}
	if ttl > maxTTL {
		return maxTTL
	}
	return ttl
}

// Mute 将指定房间的用户临时禁言，自动钳制 TTL 并拒绝禁言系统/AI 虚拟用户（userID <= 0）
func (s *MuteStore) Mute(ctx context.Context, roomID, userID int64, ttl time.Duration, reason string) error {
	if s == nil || s.rdb == nil {
		return errors.New("mute store redis client is nil")
	}
	if roomID <= 0 {
		return fmt.Errorf("invalid room_id: %d", roomID)
	}
	if userID <= 0 {
		return fmt.Errorf("refuse to mute system/bot user_id: %d", userID)
	}

	ttl = s.clampTTL(ttl)
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = DefaultMuteReason
	}
	return s.rdb.Set(ctx, MuteKey(roomID, userID), reason, ttl).Err()
}

// IsMuted 执行 O(1) GET 检查用户当前是否处于禁言中：
//   - 未禁言（redis.Nil）返回 false, "", nil
//   - 命中禁言返回 true, reason, nil
//   - Redis 异常返回 false, "", err（由上层 ws.Client 执行 Fail-Open 放行）
func (s *MuteStore) IsMuted(ctx context.Context, roomID, userID int64) (bool, string, error) {
	if userID <= 0 {
		return false, "", nil
	}
	if s == nil || s.rdb == nil {
		return false, "", errors.New("mute store redis client is nil")
	}
	reason, err := s.rdb.Get(ctx, MuteKey(roomID, userID)).Result()
	if errors.Is(err, redis.Nil) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return true, reason, nil
}

// Unmute 手动解除指定用户的临时禁言
func (s *MuteStore) Unmute(ctx context.Context, roomID, userID int64) error {
	if s == nil || s.rdb == nil {
		return errors.New("mute store redis client is nil")
	}
	return s.rdb.Del(ctx, MuteKey(roomID, userID)).Err()
}
