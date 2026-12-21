package agent

import (
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"lingmu/internal/ws"
)

const (
	DefaultMaxBatchSize       = 50
	DefaultBatchWindow        = 15 * time.Second
	DefaultMaxCompressedItems = 40
	DefaultRoomIdleTTL        = 60 * time.Second
	DefaultMaxSampleUsers     = 5
)

// CompressedItem 表示复读折叠后的单条弹幕样本
type CompressedItem struct {
	Content     string  `json:"content"`
	Count       int     `json:"count"`
	SampleUsers []int64 `json:"sample_users"`
	FirstAt     int64   `json:"first_at,omitempty"`
	LastAt      int64   `json:"last_at,omitempty"`
	priority    int
}

// ModerationBatch 表示单个房间刷出的一批待审压缩弹幕
type ModerationBatch struct {
	RoomID     int64            `json:"room_id"`
	RawCount   int              `json:"raw_count"`
	Items      []CompressedItem `json:"items"`
	WindowFrom time.Time        `json:"window_from"`
	FlushedAt  time.Time        `json:"flushed_at"`
}

// AggregatorConfig 控制按房攒批、折叠上限与空房回收参数
type AggregatorConfig struct {
	MaxBatchSize      int
	Window            time.Duration
	MaxCompressedSize int
	IdleTTL           time.Duration
	MaxSampleUsers    int
	NowFunc           func() time.Time
}

type roomWindow struct {
	msgs       []ws.Message
	firstAt    time.Time
	lastActive time.Time
}

// RoomAggregator 维护 Per-Room 微批窗口，完成复读折叠、规则预筛与空房回收
type RoomAggregator struct {
	mu    sync.Mutex
	cfg   AggregatorConfig
	rooms map[int64]*roomWindow
}

func NewRoomAggregator(cfg AggregatorConfig) *RoomAggregator {
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = DefaultMaxBatchSize
	}
	if cfg.Window <= 0 {
		cfg.Window = DefaultBatchWindow
	}
	if cfg.MaxCompressedSize <= 0 {
		cfg.MaxCompressedSize = DefaultMaxCompressedItems
	}
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = DefaultRoomIdleTTL
	}
	if cfg.MaxSampleUsers <= 0 {
		cfg.MaxSampleUsers = DefaultMaxSampleUsers
	}
	if cfg.NowFunc == nil {
		cfg.NowFunc = time.Now
	}
	return &RoomAggregator{cfg: cfg, rooms: make(map[int64]*roomWindow)}
}

// Add 合入单条弹幕；满 MaxBatchSize 时立刻刷出（被规则预筛跳过则返回 nil, rawCount）
func (a *RoomAggregator) Add(msg ws.Message) (*ModerationBatch, int) {
	now := a.cfg.NowFunc()
	a.mu.Lock()
	defer a.mu.Unlock()

	win, ok := a.rooms[msg.RoomID]
	if !ok {
		win = &roomWindow{msgs: make([]ws.Message, 0, a.cfg.MaxBatchSize)}
		a.rooms[msg.RoomID] = win
	}
	if len(win.msgs) == 0 {
		win.firstAt = now
	}
	win.lastActive = now
	win.msgs = append(win.msgs, msg)

	if len(win.msgs) < a.cfg.MaxBatchSize {
		return nil, 0
	}
	return a.flushLocked(msg.RoomID, win, now)
}

// FlushExpired 刷出超时窗口，并回收空闲超过 IdleTTL 的空房间防泄漏
func (a *RoomAggregator) FlushExpired() (batches []ModerationBatch, skippedBatches, skippedRaw int) {
	now := a.cfg.NowFunc()
	a.mu.Lock()
	defer a.mu.Unlock()

	for roomID, win := range a.rooms {
		if len(win.msgs) == 0 {
			if now.Sub(win.lastActive) >= a.cfg.IdleTTL {
				delete(a.rooms, roomID)
			}
			continue
		}
		if now.Sub(win.firstAt) < a.cfg.Window {
			continue
		}
		if b, sk := a.flushLocked(roomID, win, now); b != nil {
			batches = append(batches, *b)
		} else if sk > 0 {
			skippedBatches++
			skippedRaw += sk
		}
	}
	return batches, skippedBatches, skippedRaw
}

// FlushAll 停机时强制刷出所有残余房间并清空状态
func (a *RoomAggregator) FlushAll() (batches []ModerationBatch, skippedBatches, skippedRaw int) {
	now := a.cfg.NowFunc()
	a.mu.Lock()
	defer a.mu.Unlock()

	for roomID, win := range a.rooms {
		if len(win.msgs) > 0 {
			if b, sk := a.flushLocked(roomID, win, now); b != nil {
				batches = append(batches, *b)
			} else if sk > 0 {
				skippedBatches++
				skippedRaw += sk
			}
		}
		delete(a.rooms, roomID)
	}
	return batches, skippedBatches, skippedRaw
}

func (a *RoomAggregator) RoomCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.rooms)
}

func (a *RoomAggregator) flushLocked(roomID int64, win *roomWindow, now time.Time) (*ModerationBatch, int) {
	msgs, from := win.msgs, win.firstAt
	win.msgs = make([]ws.Message, 0, a.cfg.MaxBatchSize)
	win.firstAt = time.Time{}
	win.lastActive = now

	if len(msgs) == 0 {
		return nil, 0
	}
	items := compressBatchWithLimit(msgs, a.cfg.MaxCompressedSize, a.cfg.MaxSampleUsers)
	if ShouldSkipBatch(items) {
		return nil, len(msgs)
	}
	return &ModerationBatch{
		RoomID:     roomID,
		RawCount:   len(msgs),
		Items:      items,
		WindowFrom: from,
		FlushedAt:  now,
	}, 0
}

// CompressBatch 折叠复读弹幕并在超上限时优先保留高风险与长文本样本
func CompressBatch(msgs []ws.Message) []CompressedItem {
	return compressBatchWithLimit(msgs, DefaultMaxCompressedItems, DefaultMaxSampleUsers)
}

func compressBatchWithLimit(msgs []ws.Message, maxItems, maxSampleUsers int) []CompressedItem {
	if len(msgs) == 0 {
		return nil
	}
	if maxItems <= 0 {
		maxItems = DefaultMaxCompressedItems
	}
	if maxSampleUsers <= 0 {
		maxSampleUsers = DefaultMaxSampleUsers
	}

	type bucket struct {
		item  CompressedItem
		users map[int64]struct{}
		norm  string
		order int
	}
	byNorm := make(map[string]*bucket, len(msgs))
	list := make([]*bucket, 0, len(msgs))

	for i, m := range msgs {
		text := strings.TrimSpace(m.Content)
		norm := normalizeText(text)
		if norm == "" {
			continue
		}
		b, ok := byNorm[norm]
		if !ok {
			b = &bucket{
				item:  CompressedItem{Content: text, SampleUsers: make([]int64, 0, maxSampleUsers), FirstAt: m.CreatedAt, LastAt: m.CreatedAt},
				users: make(map[int64]struct{}, maxSampleUsers),
				norm:  norm,
				order: i,
			}
			byNorm[norm] = b
			list = append(list, b)
		}
		b.item.Count++
		if m.CreatedAt > 0 {
			if b.item.FirstAt == 0 || m.CreatedAt < b.item.FirstAt {
				b.item.FirstAt = m.CreatedAt
			}
			if m.CreatedAt > b.item.LastAt {
				b.item.LastAt = m.CreatedAt
			}
		}
		if m.UserID > 0 && len(b.item.SampleUsers) < maxSampleUsers {
			if _, seen := b.users[m.UserID]; !seen {
				b.users[m.UserID] = struct{}{}
				b.item.SampleUsers = append(b.item.SampleUsers, m.UserID)
			}
		}
	}

	for _, b := range list {
		b.item.priority = scorePriority(b.item.Content, b.norm, b.item.Count)
	}
	if len(list) > maxItems {
		sort.SliceStable(list, func(i, j int) bool {
			if list[i].item.priority != list[j].item.priority {
				return list[i].item.priority > list[j].item.priority
			}
			if ri, rj := len([]rune(list[i].item.Content)), len([]rune(list[j].item.Content)); ri != rj {
				return ri > rj
			}
			return list[i].order < list[j].order
		})
		list = list[:maxItems]
		sort.SliceStable(list, func(i, j int) bool { return list[i].order < list[j].order })
	}

	out := make([]CompressedItem, len(list))
	for i, b := range list {
		out[i] = b.item
	}
	return out
}

// ShouldSkipBatch 零成本规则预筛：全部样本均为无害水弹幕时直接跳过不调 LLM
func ShouldSkipBatch(items []CompressedItem) bool {
	for _, it := range items {
		if !isFiller(normalizeText(it.Content)) {
			return false
		}
	}
	return true
}

func normalizeText(s string) string {
	return strings.Join(strings.Fields(strings.ToLower(s)), " ")
}

var (
	riskCues = []string{
		"加v", "加微", "vx", "wx", "weixin", "微信", "v信", "微x",
		"扣扣", "扣裙", "q裙", "q群", "qq", "进群", "加群", "进裙",
		"领福利", "免费领", "私聊", "私信", "看简介", "看主页", "主页",
		"返现", "兼职", "刷单", "外挂", "代练", "电报", "tg",
		"http", "www.", ".com", ".cn", ".vip", "二维码",
	}
	fillerSet = map[string]struct{}{
		"666": {}, "233": {}, "2333": {}, "111": {}, "888": {}, "999": {},
		"哈哈": {}, "哈哈哈": {}, "哈哈哈哈": {}, "呵呵": {}, "嘿嘿": {}, "hhh": {}, "hhhh": {}, "www": {},
		"awsl": {}, "yyds": {}, "tql": {}, "nb": {}, "gg": {}, "ok": {}, "nice": {},
		"牛": {}, "牛逼": {}, "厉害": {}, "太强了": {}, "好": {}, "冲": {},
		"来了": {}, "打卡": {}, "签到": {}, "前排": {}, "围观": {},
		"主播好": {}, "好听": {}, "好看": {}, "加油": {}, "棒": {}, "赞": {}, "泪目": {}, "绝了": {}, "笑死": {},
	}
)

func hasRiskCue(norm string) bool {
	for _, kw := range riskCues {
		if strings.Contains(norm, kw) {
			return true
		}
	}
	// 连续 5 位以上非单数字重复串（疑似 QQ/微信/手机号）
	run, same := 0, true
	var first rune
	for _, r := range norm {
		if r >= '0' && r <= '9' {
			if run == 0 {
				first, same = r, true
			} else if r != first {
				same = false
			}
			if run++; run >= 5 && !same {
				return true
			}
		} else {
			run = 0
		}
	}
	return false
}

func isFiller(norm string) bool {
	if norm == "" {
		return true
	}
	if hasRiskCue(norm) {
		return false
	}
	if _, ok := fillerSet[norm]; ok {
		return true
	}

	var first rune
	n, allSame, allDigits, hasWord, hasLatin, hasDigit := 0, true, true, false, false, false
	for _, r := range norm {
		if n == 0 {
			first = r
		} else if r != first {
			allSame = false
		}
		n++
		if unicode.Is(unicode.Han, r) || unicode.IsLetter(r) || unicode.IsDigit(r) {
			hasWord = true
		}
		if unicode.IsDigit(r) {
			hasDigit = true
		} else {
			allDigits = false
			if unicode.IsLetter(r) && !unicode.Is(unicode.Han, r) {
				hasLatin = true
			}
		}
	}
	if !hasWord || allSame {
		return true
	}
	if allDigits && strings.HasPrefix(norm, "233") && strings.TrimRight(norm, "3") == "2" {
		return true
	}
	return n <= 2 && !(hasLatin && hasDigit)
}

func scorePriority(content, norm string, count int) int {
	if isFiller(norm) {
		return -100
	}
	score := 10
	if hasRiskCue(norm) {
		score += 40
	}
	var hasDigit, hasLatin, hasSym bool
	runes := 0
	for _, r := range content {
		runes++
		switch {
		case r >= '0' && r <= '9':
			hasDigit = true
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z'):
			hasLatin = true
		case strings.ContainsRune("+@_*./", r):
			hasSym = true
		}
	}
	if hasDigit && hasLatin {
		score += 20
	} else if hasDigit {
		score += 10
	}
	if hasSym {
		score += 10
	}
	score += min(runes, 20)
	if count >= 3 {
		score += 15
	}
	return score
}
