package repo

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// stubSQLRecorder 轻量级 database/sql/driver 测试桩，用于在无外部 MySQL 环境下
// 验证 GORM 生成的真实 SQL、绑定参数与结果集映射逻辑。
type recordedSQL struct {
	query string
	args  []driver.NamedValue
}

type stubSQLState struct {
	mu      sync.Mutex
	queries []recordedSQL
	nextID  int64
	rows    *stubRowsSpec
}

type stubRowsSpec struct {
	cols []string
	data [][]driver.Value
}

type stubConnector struct{ state *stubSQLState }

func (c *stubConnector) Connect(context.Context) (driver.Conn, error) {
	return &stubConn{state: c.state}, nil
}
func (c *stubConnector) Driver() driver.Driver { return stubDriver{} }

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) { return nil, nil }

type stubConn struct{ state *stubSQLState }

func (c *stubConn) Prepare(string) (driver.Stmt, error) { return nil, nil }
func (c *stubConn) Close() error                        { return nil }
func (c *stubConn) Begin() (driver.Tx, error)           { return stubTx{}, nil }

func (c *stubConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, recordedSQL{query: query, args: append([]driver.NamedValue(nil), args...)})
	c.state.nextID++
	return stubResult{lastID: c.state.nextID, affected: 1}, nil
}

func (c *stubConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, recordedSQL{query: query, args: append([]driver.NamedValue(nil), args...)})
	if c.state.rows == nil {
		return &stubRows{}, nil
	}
	return &stubRows{cols: c.state.rows.cols, data: c.state.rows.data}, nil
}

type stubTx struct{}

func (stubTx) Commit() error   { return nil }
func (stubTx) Rollback() error { return nil }

type stubResult struct {
	lastID   int64
	affected int64
}

func (r stubResult) LastInsertId() (int64, error) { return r.lastID, nil }
func (r stubResult) RowsAffected() (int64, error) { return r.affected, nil }

type stubRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *stubRows) Columns() []string { return r.cols }
func (r *stubRows) Close() error      { return nil }
func (r *stubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func newStubGormDB(t *testing.T, state *stubSQLState) *gorm.DB {
	t.Helper()
	sqlDB := sql.OpenDB(&stubConnector{state: state})
	t.Cleanup(func() { _ = sqlDB.Close() })

	db, err := gorm.Open(mysql.New(mysql.Config{
		Conn:                      sqlDB,
		SkipInitializeWithVersion: true,
	}), &gorm.Config{
		SkipDefaultTransaction: true,
	})
	if err != nil {
		t.Fatalf("open stub gorm db: %v", err)
	}
	return db
}

func TestAuditRepoCreateValidationAndInsert(t *testing.T) {
	state := &stubSQLState{}
	db := newStubGormDB(t, state)
	r := &AuditRepo{db: db}
	ctx := context.Background()

	if (AgentAuditLog{}).TableName() != "agent_audit_logs" {
		t.Fatalf("unexpected table name: %s", (AgentAuditLog{}).TableName())
	}

	// 参数校验
	if err := r.Create(ctx, nil); err == nil {
		t.Fatalf("expected error for nil entry")
	}
	if err := r.Create(ctx, &AgentAuditLog{RoomID: 1001, Action: "  "}); err == nil {
		t.Fatalf("expected error for empty action")
	}

	// 正常写入：超长中文 Reason 应按 rune 截断为 512 字符，CreatedAt 自动填充，ID 回填
	longReason := strings.Repeat("违", 600)
	entry := &AgentAuditLog{
		RoomID:           1001,
		TargetUserID:     99,
		Action:           AuditActionMuteUser,
		Reason:           longReason,
		Evidence:         `[{"user_id":99,"content":"加v领福利"}]`,
		ToolCalls:        2,
		PromptTokens:     320,
		CompletionTokens: 85,
		LatencyMs:        940,
	}
	if err := r.Create(ctx, entry); err != nil {
		t.Fatalf("Create audit log failed: %v", err)
	}
	if entry.ID != 1 {
		t.Fatalf("expected auto-increment ID=1, got %d", entry.ID)
	}
	if entry.CreatedAt.IsZero() {
		t.Fatalf("expected CreatedAt auto-populated")
	}
	if len([]rune(entry.Reason)) != maxAuditReasonRunes {
		t.Fatalf("expected Reason truncated to %d runes, got %d", maxAuditReasonRunes, len([]rune(entry.Reason)))
	}
	if len(state.queries) != 1 || !strings.Contains(state.queries[0].query, "INSERT INTO `agent_audit_logs`") {
		t.Fatalf("expected INSERT INTO agent_audit_logs, got %+v", state.queries)
	}
}

func TestDanmakuRepoRecentByUserOrderAndClamp(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	t1 := now.Add(-2 * time.Minute)
	t2 := now.Add(-1 * time.Minute)

	// 模拟数据库按 created_at DESC 返回：先新(t2)后旧(t1)
	state := &stubSQLState{
		rows: &stubRowsSpec{
			cols: []string{"id", "msg_id", "room_id", "user_id", "content", "color", "sent_at", "created_at"},
			data: [][]driver.Value{
				{int64(2), "m2", int64(1001), int64(88), "加v信123", "#ffffff", t2.UnixMilli(), t2},
				{int64(1), "m1", int64(1001), int64(88), "进群领福利", "#ffffff", t1.UnixMilli(), t1},
			},
		},
	}
	db := newStubGormDB(t, state)
	r := &DanmakuRepo{db: db}

	rows, err := r.RecentByUser(context.Background(), 1001, 88, 0, 999)
	if err != nil {
		t.Fatalf("RecentByUser failed: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rows))
	}
	// 验证已反转为时间正序（旧 -> 新）
	if rows[0].MsgID != "m1" || rows[1].MsgID != "m2" {
		t.Fatalf("expected chronological order [m1, m2], got [%s, %s]", rows[0].MsgID, rows[1].MsgID)
	}
	if len(state.queries) != 1 {
		t.Fatalf("expected 1 SQL query, got %d", len(state.queries))
	}
	sqlStr := state.queries[0].query
	if !strings.Contains(sqlStr, "room_id = ? AND user_id = ? AND created_at >= ?") ||
		!strings.Contains(sqlStr, "ORDER BY created_at DESC, id DESC") ||
		!strings.Contains(sqlStr, "LIMIT ?") {
		t.Fatalf("unexpected RecentByUser SQL: %s", sqlStr)
	}
	args := state.queries[0].args
	if len(args) != 4 || args[3].Value != int64(50) {
		t.Fatalf("expected LIMIT clamped to 50 in bound args, got %+v", args)
	}
}
