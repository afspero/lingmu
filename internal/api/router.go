package api

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/pprof"
	"strconv"

	"lingmu/internal/ws"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// Upgrader WebSocket 升级器（本地调试允许跨域）
var Upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// HistoryReader 抽象历史弹幕读取能力
type HistoryReader interface {
	Recent(ctx context.Context, roomID int64, limit int64) ([][]byte, error)
}

// FallbackHistoryReader 组合「Redis 热缓存 + MySQL 冷持久化」：
// Redis 未命中或异常时自动回源 MySQL，并按时间正序回填 Redis
type FallbackHistoryReader struct {
	primary  HistoryReader
	fallback HistoryReader
	backfill ws.HistorySaver
}

func NewFallbackHistoryReader(primary, fallback HistoryReader, backfill ws.HistorySaver) *FallbackHistoryReader {
	return &FallbackHistoryReader{primary: primary, fallback: fallback, backfill: backfill}
}

func (r *FallbackHistoryReader) Recent(ctx context.Context, roomID int64, limit int64) ([][]byte, error) {
	if r.primary != nil {
		if msgs, err := r.primary.Recent(ctx, roomID, limit); err == nil && len(msgs) > 0 {
			return msgs, nil
		} else if err != nil {
			log.Printf("room %d redis history read error (fallback mysql): %v", roomID, err)
		}
	}
	if r.fallback == nil {
		return [][]byte{}, nil
	}

	msgs, err := r.fallback.Recent(ctx, roomID, limit)
	if err != nil {
		return nil, err
	}
	if r.backfill != nil {
		for _, payload := range msgs {
			if err := r.backfill.Save(ctx, roomID, payload); err != nil {
				log.Printf("room %d backfill redis history error: %v", roomID, err)
				break
			}
		}
	}
	return msgs, nil
}

// NewRouter 装配所有 HTTP / WebSocket / pprof 路由
func NewRouter(hub *ws.Hub, history HistoryReader) *gin.Engine {
	r := gin.Default()
	registerPprof(r)
	r.GET("/", func(c *gin.Context) { c.File("web/index.html") })
	r.GET("/ws", handleWebSocket(hub))
	r.GET("/api/history", handleHistory(history))
	return r
}

func handleWebSocket(hub *ws.Hub) gin.HandlerFunc {
	return func(c *gin.Context) {
		roomID, err := strconv.ParseInt(c.Query("room_id"), 10, 64)
		if err != nil || roomID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid room_id"})
			return
		}
		userID, err := strconv.ParseInt(c.Query("user_id"), 10, 64)
		if err != nil || userID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user_id"})
			return
		}

		conn, err := Upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			log.Printf("WebSocket upgrade error: %v", err)
			return
		}

		client := ws.NewClient(conn, roomID, userID, nil)
		hub.Join(roomID, client)
		go client.WritePump()
		client.ReadPump()
	}
}

func handleHistory(history HistoryReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		roomID, err := strconv.ParseInt(c.Query("room_id"), 10, 64)
		if err != nil || roomID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid room_id"})
			return
		}
		limit, err := strconv.ParseInt(c.DefaultQuery("limit", "50"), 10, 64)
		if err != nil || limit <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return
		}
		if history == nil {
			c.JSON(http.StatusOK, gin.H{"room_id": roomID, "count": 0, "messages": []json.RawMessage{}})
			return
		}

		byteList, err := history.Recent(c.Request.Context(), roomID, limit)
		if err != nil {
			log.Printf("room %d fetch history error: %v", roomID, err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to load history"})
			return
		}

		// 用 json.RawMessage 原样嵌入合法 JSON 字节，避免被 Base64 编码
		messages := make([]json.RawMessage, 0, len(byteList))
		for _, item := range byteList {
			messages = append(messages, json.RawMessage(item))
		}
		c.JSON(http.StatusOK, gin.H{"room_id": roomID, "count": len(messages), "messages": messages})
	}
}

func registerPprof(r *gin.Engine) {
	p := r.Group("/debug/pprof")
	p.GET("/", gin.WrapF(pprof.Index))
	p.GET("/cmdline", gin.WrapF(pprof.Cmdline))
	p.GET("/profile", gin.WrapF(pprof.Profile))
	p.POST("/symbol", gin.WrapF(pprof.Symbol))
	p.GET("/symbol", gin.WrapF(pprof.Symbol))
	p.GET("/trace", gin.WrapF(pprof.Trace))
	for _, name := range []string{"allocs", "block", "goroutine", "heap", "mutex", "threadcreate"} {
		p.GET("/"+name, gin.WrapH(pprof.Handler(name)))
	}
}
