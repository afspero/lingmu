package repo

import (
	"testing"
	"time"

	"lingmu/internal/ws"
)

func TestRecordMessageRoundTrip(t *testing.T) {
	ts := time.Now().Truncate(time.Millisecond).UnixMilli()
	orig := ws.Message{
		MsgID:     "01955555-0000-7000-8000-000000000001",
		RoomID:    1001,
		UserID:    42,
		Content:   "666666",
		Color:     "", // 空颜色应自动补全为 #ffffff
		SentAt:    ts - 10,
		CreatedAt: ts,
	}

	rec := RecordFromMessage(orig)
	if rec.Color != "#ffffff" {
		t.Fatalf("expected default color #ffffff, got %q", rec.Color)
	}
	if rec.CreatedAt.UnixMilli() != ts {
		t.Fatalf("expected CreatedAt millis %d, got %d", ts, rec.CreatedAt.UnixMilli())
	}

	back := RecordToMessage(rec)
	if back.MsgID != orig.MsgID || back.RoomID != orig.RoomID || back.UserID != orig.UserID ||
		back.Content != orig.Content || back.Color != "#ffffff" || back.CreatedAt != ts {
		t.Fatalf("round-trip mismatch: got %+v", back)
	}
}
