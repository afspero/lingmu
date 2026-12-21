package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	defaultLLMTimeout = 15 * time.Second
	defaultLLMRetries = 2
)

// ChatMessage 对齐 OpenAI Chat Completions 消息结构（system / user / assistant / tool）
type ChatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
}

type ToolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"`
	Function ToolCallFunction `json:"function"`
}

type ToolCallFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type ToolSpec struct {
	Type     string           `json:"type"`
	Function ToolFunctionSpec `json:"function"`
}

type ToolFunctionSpec struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

type TokenUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
}

type ChatRequest struct {
	Messages []ChatMessage
	Tools    []ToolSpec
}

type ChatResponse struct {
	Content   string
	ToolCalls []ToolCall
	Usage     TokenUsage
}

// ChatModel 抽象大模型对话能力（生产接 OpenAICompatClient，单测注入 FakeChatModel）
type ChatModel interface {
	Chat(ctx context.Context, req ChatRequest) (ChatResponse, error)
}

type LLMConfig struct {
	BaseURL     string
	APIKey      string
	Model       string
	HTTPTimeout time.Duration
	MaxRetries  int
	HTTPClient  *http.Client
}

// LLMConfigView 为对外展示的脱敏配置快照（绝不回传明文 API Key）
type LLMConfigView struct {
	BaseURL      string `json:"base_url"`
	Model        string `json:"model"`
	HasAPIKey    bool   `json:"has_api_key"`
	APIKeyMasked string `json:"api_key_masked"`
}

// OpenAICompatClient 基于标准库 net/http 实现 OpenAI 兼容协议客户端（适配 DeepSeek / 通义 / Gemini / Ollama，支持并发安全热更新）
type OpenAICompatClient struct {
	mu         sync.RWMutex
	baseURL    string
	endpoint   string
	apiKey     string
	model      string
	maxRetries int
	httpClient *http.Client
}

func NewOpenAICompatClient(cfg LLMConfig) (*OpenAICompatClient, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	model := strings.TrimSpace(cfg.Model)
	if base == "" || model == "" {
		return nil, errors.New("llm base_url and model are required")
	}
	timeout := cfg.HTTPTimeout
	if timeout <= 0 {
		timeout = defaultLLMTimeout
	}
	retries := cfg.MaxRetries
	if retries < 0 {
		retries = 0
	} else if retries == 0 {
		retries = defaultLLMRetries
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	return &OpenAICompatClient{
		baseURL:    base,
		endpoint:   base + "/chat/completions",
		apiKey:     strings.TrimSpace(cfg.APIKey),
		model:      model,
		maxRetries: retries,
		httpClient: hc,
	}, nil
}

// UpdateConfig 支持运行期零重启热更新模型配置；apiKey 留空且 clearKey=false 时保留原密钥
func (c *OpenAICompatClient) UpdateConfig(baseURL, model, apiKey string, clearKey bool) error {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	model = strings.TrimSpace(model)
	if base == "" || model == "" {
		return errors.New("base_url and model are required")
	}
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		return errors.New("base_url must start with http:// or https://")
	}

	c.mu.Lock()
	c.baseURL = base
	c.endpoint = base + "/chat/completions"
	c.model = model
	if clearKey {
		c.apiKey = ""
	} else if key := strings.TrimSpace(apiKey); key != "" {
		c.apiKey = key
	}
	c.mu.Unlock()
	return nil
}

// ConfigView 返回当前配置的脱敏视图
func (c *OpenAICompatClient) ConfigView() LLMConfigView {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return LLMConfigView{
		BaseURL:      c.baseURL,
		Model:        c.model,
		HasAPIKey:    c.apiKey != "",
		APIKeyMasked: maskSecret(c.apiKey),
	}
}

// TestConnection 用指定或当前配置发起一次极简探测，验证地址、模型名与密钥是否可用
func (c *OpenAICompatClient) TestConnection(ctx context.Context, baseURL, model, apiKey string) (string, error) {
	c.mu.RLock()
	curBase, curModel, curKey := c.baseURL, c.model, c.apiKey
	c.mu.RUnlock()

	if strings.TrimSpace(baseURL) == "" {
		baseURL = curBase
	}
	if strings.TrimSpace(model) == "" {
		model = curModel
	}
	if strings.TrimSpace(apiKey) == "" {
		apiKey = curKey
	}
	tmp, err := NewOpenAICompatClient(LLMConfig{
		BaseURL:     baseURL,
		Model:       model,
		APIKey:      apiKey,
		HTTPTimeout: 10 * time.Second,
		MaxRetries:  0,
	})
	if err != nil {
		return "", err
	}
	resp, err := tmp.Chat(ctx, ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "请仅回复 OK 两个字母"}},
	})
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(resp.Content), nil
}

func maskSecret(s string) string {
	if s == "" {
		return ""
	}
	r := []rune(s)
	if len(r) <= 8 {
		return "****"
	}
	return string(r[:4]) + "****" + string(r[len(r)-4:])
}

type openAIReqBody struct {
	Model       string        `json:"model"`
	Messages    []ChatMessage `json:"messages"`
	Tools       []ToolSpec    `json:"tools,omitempty"`
	Temperature float64       `json:"temperature"`
}

type openAIRespBody struct {
	Choices []struct {
		Message ChatMessage `json:"message"`
	} `json:"choices"`
	Usage TokenUsage `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

func (c *OpenAICompatClient) Chat(ctx context.Context, req ChatRequest) (ChatResponse, error) {
	c.mu.RLock()
	endpoint, apiKey, model := c.endpoint, c.apiKey, c.model
	c.mu.RUnlock()

	payload, err := json.Marshal(openAIReqBody{
		Model:       model,
		Messages:    req.Messages,
		Tools:       req.Tools,
		Temperature: 0.1,
	})
	if err != nil {
		return ChatResponse{}, err
	}

	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(attempt*attempt) * 200 * time.Millisecond
			select {
			case <-ctx.Done():
				return ChatResponse{}, ctx.Err()
			case <-time.After(backoff):
			}
		}

		resp, retryable, err := c.doOnce(ctx, endpoint, apiKey, payload)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if !retryable || ctx.Err() != nil {
			break
		}
	}
	return ChatResponse{}, lastErr
}

func (c *OpenAICompatClient) doOnce(ctx context.Context, endpoint, apiKey string, payload []byte) (ChatResponse, bool, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return ChatResponse{}, false, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+apiKey)
	}

	httpResp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return ChatResponse{}, ctx.Err() == nil, err
	}
	defer httpResp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(httpResp.Body, 2<<20))
	if err != nil {
		return ChatResponse{}, true, err
	}
	if httpResp.StatusCode == http.StatusTooManyRequests || httpResp.StatusCode >= 500 {
		return ChatResponse{}, true, fmt.Errorf("llm http %d: %s", httpResp.StatusCode, strings.TrimSpace(string(body)))
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		return ChatResponse{}, false, fmt.Errorf("llm http %d: %s", httpResp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed openAIRespBody
	if err := json.Unmarshal(body, &parsed); err != nil {
		return ChatResponse{}, false, fmt.Errorf("decode llm response: %w", err)
	}
	if parsed.Error != nil && parsed.Error.Message != "" {
		return ChatResponse{}, false, errors.New(parsed.Error.Message)
	}
	if len(parsed.Choices) == 0 {
		return ChatResponse{}, false, errors.New("llm returned empty choices")
	}
	msg := parsed.Choices[0].Message
	return ChatResponse{
		Content:   msg.Content,
		ToolCalls: msg.ToolCalls,
		Usage:     parsed.Usage,
	}, false, nil
}
