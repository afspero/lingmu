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

// OpenAICompatClient 基于标准库 net/http 实现 OpenAI 兼容协议客户端（适配 DeepSeek / 通义 / Gemini / Ollama）
type OpenAICompatClient struct {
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
		endpoint:   base + "/chat/completions",
		apiKey:     strings.TrimSpace(cfg.APIKey),
		model:      model,
		maxRetries: retries,
		httpClient: hc,
	}, nil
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
	payload, err := json.Marshal(openAIReqBody{
		Model:       c.model,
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

		resp, retryable, err := c.doOnce(ctx, payload)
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

func (c *OpenAICompatClient) doOnce(ctx context.Context, payload []byte) (ChatResponse, bool, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return ChatResponse{}, false, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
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
