package ws

const (
	// MsgTypeDanmaku 普通观众弹幕（协议层省略输出，服务端强制覆盖防客户端伪造）
	MsgTypeDanmaku = ""
	// MsgTypeSystem 系统单播提示（如限流、禁言通知，UserID = 0）
	MsgTypeSystem = "system"
	// MsgTypeAI AI 房管全房警示（UserID = BotUserID）
	MsgTypeAI = "ai"
	// BotUserID AI 房管固定虚拟用户 ID（<= 0，便于消费端与禁言层识别防自激/防误封）
	BotUserID int64 = -1
)

// Message 定义弹幕消息协议结构体，JSON tag 与 web/index.html 对齐
// 服务端统一强制覆盖 MsgID / RoomID / UserID / MsgType / CreatedAt，防止客户端伪造
type Message struct {
	MsgID     string `json:"msg_id,omitempty"`
	RoomID    int64  `json:"room_id"`
	UserID    int64  `json:"user_id"`
	MsgType   string `json:"msg_type,omitempty"`
	Content   string `json:"content"`
	Color     string `json:"color"`
	SentAt    int64  `json:"sent_at,omitempty"`
	CreatedAt int64  `json:"created_at,omitempty"`
}
