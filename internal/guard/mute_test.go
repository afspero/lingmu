package guard

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// fakeRedisServer 为单元测试提供零外部依赖的极简 RESP2 内存 Redis 服务（支持 SET EX/PX、GET、DEL、PING）
type fakeRedisEntry struct {
	val       string
	expiresAt time.Time
	ttl       time.Duration
}

type fakeRedisServer struct {
	ln      net.Listener
	mu      sync.Mutex
	data    map[string]fakeRedisEntry
	conns   map[net.Conn]struct{}
	closed  bool
	closeWg sync.WaitGroup
}

func startFakeRedis(t *testing.T) *fakeRedisServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake redis: %v", err)
	}
	s := &fakeRedisServer{
		ln:    ln,
		data:  make(map[string]fakeRedisEntry),
		conns: make(map[net.Conn]struct{}),
	}
	s.closeWg.Add(1)
	go func() {
		defer s.closeWg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				_ = conn.Close()
				return
			}
			s.conns[conn] = struct{}{}
			s.mu.Unlock()

			s.closeWg.Add(1)
			go s.handleConn(conn)
		}
	}()
	t.Cleanup(s.Close)
	return s
}

func (s *fakeRedisServer) Addr() string {
	return s.ln.Addr().String()
}

func (s *fakeRedisServer) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	_ = s.ln.Close()
	s.closeWg.Wait()
}

func (s *fakeRedisServer) getEntry(key string) (fakeRedisEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return fakeRedisEntry{}, false
	}
	if !e.expiresAt.IsZero() && time.Now().After(e.expiresAt) {
		delete(s.data, key)
		return fakeRedisEntry{}, false
	}
	return e, true
}

func (s *fakeRedisServer) handleConn(conn net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
		s.closeWg.Done()
	}()

	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "PING":
			_, _ = w.WriteString("+PONG\r\n")
		case "CLIENT":
			_, _ = w.WriteString("+OK\r\n")
		case "SET":
			if len(args) < 3 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
				break
			}
			entry := fakeRedisEntry{val: args[2]}
			for i := 3; i+1 < len(args); i += 2 {
				opt := strings.ToUpper(args[i])
				n, convErr := strconv.ParseInt(args[i+1], 10, 64)
				if convErr != nil {
					continue
				}
				switch opt {
				case "EX":
					entry.ttl = time.Duration(n) * time.Second
					entry.expiresAt = time.Now().Add(entry.ttl)
				case "PX":
					entry.ttl = time.Duration(n) * time.Millisecond
					entry.expiresAt = time.Now().Add(entry.ttl)
				}
			}
			s.mu.Lock()
			s.data[args[1]] = entry
			s.mu.Unlock()
			_, _ = w.WriteString("+OK\r\n")
		case "GET":
			if len(args) < 2 {
				_, _ = w.WriteString("-ERR wrong number of arguments\r\n")
				break
			}
			e, ok := s.getEntry(args[1])
			if !ok {
				_, _ = w.WriteString("$-1\r\n")
			} else {
				_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(e.val), e.val)
			}
		case "DEL":
			var deleted int
			s.mu.Lock()
			for _, k := range args[1:] {
				if _, ok := s.data[k]; ok {
					delete(s.data, k)
					deleted++
				}
			}
			s.mu.Unlock()
			_, _ = fmt.Fprintf(w, ":%d\r\n", deleted)
		default:
			_, _ = fmt.Fprintf(w, "-ERR unknown command '%s'\r\n", cmd)
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("unexpected RESP prefix: %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		lenLine = strings.TrimRight(lenLine, "\r\n")
		if !strings.HasPrefix(lenLine, "$") {
			return nil, fmt.Errorf("unexpected bulk prefix: %q", lenLine)
		}
		size, err := strconv.Atoi(lenLine[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2) // payload + \r\n
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func newTestRedisClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr:            addr,
		Protocol:        2,
		DisableIdentity: true,
		MaxRetries:      0,
		DialTimeout:     300 * time.Millisecond,
		ReadTimeout:     300 * time.Millisecond,
		WriteTimeout:    300 * time.Millisecond,
	})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestMuteStoreHitClampAndGuards(t *testing.T) {
	srv := startFakeRedis(t)
	rdb := newTestRedisClient(t, srv.Addr())
	store := NewMuteStore(rdb)
	ctx := context.Background()

	// 1. 禁止禁言系统/AI 虚拟用户（userID <= 0）
	if err := store.Mute(ctx, 1001, 0, 2*time.Minute, "bad"); err == nil {
		t.Fatalf("expected error when muting user_id=0")
	}
	if err := store.Mute(ctx, 1001, -1, 2*time.Minute, "bad"); err == nil {
		t.Fatalf("expected error when muting bot user_id=-1")
	}

	// 2. 未禁言用户返回 false, "", nil
	muted, reason, err := store.IsMuted(ctx, 1001, 42)
	if err != nil || muted || reason != "" {
		t.Fatalf("expected unmuted, got muted=%v reason=%q err=%v", muted, reason, err)
	}

	// 3. 写入禁言：TTL 小于 60s 应被钳制为 60s
	if err := store.Mute(ctx, 1001, 42, 10*time.Second, "谐音引流广告"); err != nil {
		t.Fatalf("mute failed: %v", err)
	}
	muted, reason, err = store.IsMuted(ctx, 1001, 42)
	if err != nil || !muted || reason != "谐音引流广告" {
		t.Fatalf("expected muted with reason, got muted=%v reason=%q err=%v", muted, reason, err)
	}
	entry, ok := srv.getEntry(MuteKey(1001, 42))
	if !ok || entry.ttl != MinMuteTTL {
		t.Fatalf("expected TTL clamped to %v, got ok=%v ttl=%v", MinMuteTTL, ok, entry.ttl)
	}

	// 4. 房间隔离：同用户在 1002 房间不受影响
	mutedOtherRoom, _, err := store.IsMuted(ctx, 1002, 42)
	if err != nil || mutedOtherRoom {
		t.Fatalf("expected room isolation for room 1002, got muted=%v err=%v", mutedOtherRoom, err)
	}

	// 5. TTL 超过 600s 应被钳制为 600s，且空原因回退默认文案
	if err := store.Mute(ctx, 1001, 43, 2*time.Hour, "   "); err != nil {
		t.Fatalf("mute with large ttl failed: %v", err)
	}
	entry, ok = srv.getEntry(MuteKey(1001, 43))
	if !ok || entry.ttl != MaxMuteTTL || entry.val != DefaultMuteReason {
		t.Fatalf("expected TTL=%v default reason=%q, got ok=%v ttl=%v val=%q",
			MaxMuteTTL, DefaultMuteReason, ok, entry.ttl, entry.val)
	}

	// 6. Unmute 后立即解除
	if err := store.Unmute(ctx, 1001, 42); err != nil {
		t.Fatalf("unmute failed: %v", err)
	}
	muted, _, err = store.IsMuted(ctx, 1001, 42)
	if err != nil || muted {
		t.Fatalf("expected unmuted after Unmute, got muted=%v err=%v", muted, err)
	}
}

func TestMuteStoreTTLExpiration(t *testing.T) {
	srv := startFakeRedis(t)
	rdb := newTestRedisClient(t, srv.Addr())
	// 单测中覆盖 minTTL 为短时长，真实走 Redis PX 过期逻辑验证自动解封
	store := &MuteStore{
		rdb:    rdb,
		minTTL: 50 * time.Millisecond,
		maxTTL: MaxMuteTTL,
	}
	ctx := context.Background()

	if err := store.Mute(ctx, 2001, 77, 120*time.Millisecond, "刷屏带节奏"); err != nil {
		t.Fatalf("mute failed: %v", err)
	}
	muted, reason, err := store.IsMuted(ctx, 2001, 77)
	if err != nil || !muted || reason != "刷屏带节奏" {
		t.Fatalf("expected muted immediately, got muted=%v reason=%q err=%v", muted, reason, err)
	}

	time.Sleep(180 * time.Millisecond)

	muted, reason, err = store.IsMuted(ctx, 2001, 77)
	if err != nil || muted || reason != "" {
		t.Fatalf("expected auto-unmute after TTL expiry, got muted=%v reason=%q err=%v", muted, reason, err)
	}
}

func TestMuteStoreRedisDisconnectReturnsErrorForFailOpen(t *testing.T) {
	srv := startFakeRedis(t)
	rdb := newTestRedisClient(t, srv.Addr())
	store := NewMuteStore(rdb)

	// 先关闭 fake Redis 模拟连接断开
	srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	muted, _, err := store.IsMuted(ctx, 3001, 88)
	if err == nil {
		t.Fatalf("expected error when Redis is disconnected so caller can Fail-Open")
	}
	if muted {
		t.Fatalf("expected muted=false on Redis error")
	}
}
