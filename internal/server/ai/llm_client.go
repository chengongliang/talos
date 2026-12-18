package ai

import (
	"Talos/conf"
	"Talos/internal/pkg/telemetry"
	"Talos/internal/server/store"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

// ChatMessage matches OpenAI Chat Completions message structure.
type ChatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
}

// ToolCall represents a single model-initiated tool invocation.
type ToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// ToolTrace records each tool invocation made during an AI chat turn.
type ToolTrace struct {
	Tool   string `json:"tool"`
	Args   string `json:"args"`
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// ChatRequest accepts either a quick prompt or full conversation history.
type ChatRequest struct {
	Prompt   string        `json:"prompt"`
	Messages []ChatMessage `json:"messages"`
	Caller   string        `json:"caller"`
}

// ChatResponse returns the model's final diagnosis/reply and tool execution trace.
type ChatResponse struct {
	RequestID  string      `json:"request_id"`
	Reply      string      `json:"reply"`
	Model      string      `json:"model"`
	ToolTraces []ToolTrace `json:"tool_traces,omitempty"`
}

// LLMClient connects to any OpenAI-compatible Chat Completions endpoint for natural-language ops and root-cause diagnosis.
type LLMClient struct {
	cfg     conf.AIConf
	repo    *store.Repo
	toolset *Toolset
	http    *http.Client
}

// NewLLMClient creates an OpenAI-compatible AI client.
func NewLLMClient(cfg conf.AIConf, repo *store.Repo, toolset *Toolset) *LLMClient {
	timeout := time.Duration(cfg.TimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 45 * time.Second
	}
	return &LLMClient{
		cfg:     cfg,
		repo:    repo,
		toolset: toolset,
		http:    &http.Client{Timeout: timeout},
	}
}

// Chat runs a multi-turn tool-calling conversation against the configured LLM endpoint.
func (c *LLMClient) Chat(ctx context.Context, req ChatRequest) (response *ChatResponse, err error) {
	ctx, id := withRequest(ctx)
	defer func() {
		recordOutcome(ctx, c.repo, "ai", req.Caller, "ai_chat", "chat", id, err == nil && response != nil)
	}()
	if !c.cfg.Enabled {
		return nil, fmt.Errorf("AI module is disabled in server configuration")
	}
	if strings.TrimSpace(c.cfg.BaseURL) == "" {
		return nil, fmt.Errorf("ai.base_url is not configured")
	}

	caller := req.Caller
	if caller == "" {
		caller = "ai-chat"
	}

	msgs := make([]ChatMessage, 0, len(req.Messages)+2)
	msgs = append(msgs, ChatMessage{
		Role: "system",
		Content: fmt.Sprintf(
			"You are Talos Ops AI, an infrastructure reliability assistant. Use the provided tools to inspect nodes, host load metrics, supervised services, heal events, and remote logs. Read-only mode is currently %v. Answer concisely and ground all claims in tool outputs.",
			c.cfg.ReadOnlyMode,
		),
	})
	if len(req.Messages) > 0 {
		msgs = append(msgs, req.Messages...)
	} else if strings.TrimSpace(req.Prompt) != "" {
		msgs = append(msgs, ChatMessage{Role: "user", Content: req.Prompt})
	} else {
		return nil, fmt.Errorf("prompt or messages is required")
	}

	var traces []ToolTrace
	toolsPayload := c.toolset.OpenAITools()

	for round := 0; round < 6; round++ {
		assistantMsg, err := c.callCompletions(ctx, msgs, toolsPayload)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, *assistantMsg)

		if len(assistantMsg.ToolCalls) == 0 {
			return &ChatResponse{
				RequestID:  id,
				Reply:      assistantMsg.Content,
				Model:      c.cfg.Model,
				ToolTraces: traces,
			}, nil
		}

		for _, tc := range assistantMsg.ToolCalls {
			rawArgs := json.RawMessage(tc.Function.Arguments)
			if len(rawArgs) == 0 {
				rawArgs = json.RawMessage(`{}`)
			}
			res, execErr := c.toolset.Execute(ctx, "ai", caller, tc.Function.Name, rawArgs)
			trace := ToolTrace{
				Tool: tc.Function.Name,
				Args: tc.Function.Arguments,
			}
			var toolContent string
			if execErr != nil {
				trace.Error = execErr.Error()
				toolContent = fmt.Sprintf(`{"error": %q}`, execErr.Error())
			} else {
				b, _ := json.Marshal(res)
				toolContent = string(b)
				if len(toolContent) > 8192 {
					trace.Result = toolContent[:8192] + "...(truncated)"
				} else {
					trace.Result = toolContent
				}
			}
			traces = append(traces, trace)
			msgs = append(msgs, ChatMessage{
				Role:       "tool",
				ToolCallID: tc.ID,
				Content:    toolContent,
			})
		}
	}

	return nil, fmt.Errorf("exceeded maximum tool-calling iterations")
}

// DiagnoseHealEvent invokes the configured LLM to produce a concise root-cause summary for a heal event.
func (c *LLMClient) DiagnoseHealEvent(ctx context.Context, ev *store.HealEvent, node *store.Node) string {
	if !c.cfg.Enabled || strings.TrimSpace(c.cfg.BaseURL) == "" || ev == nil {
		return ""
	}
	success := false
	defer func() { recordOutcome(ctx, c.repo, "ai", "system", "auto_diagnosis", ev.EventID, ev.EventID, success) }()
	nodeInfo := ev.NodeID
	if node != nil {
		nodeInfo = fmt.Sprintf("%s (%s, %s, %d cores)", node.Hostname, node.PrimaryIP, node.Platform, node.CPUCores)
	}
	prompt := fmt.Sprintf(
		"服务自愈事件自动根因诊断：\n节点: %s\n服务: %s (env=%s)\n事件类型: %s\n异常原因: %s\n重启次数: %d/%d\n节点负载快照: %s\n错误日志快照:\n%s\n自愈命令输出:\n%s\n\n请用200字以内总结最可能的根因和下一步人工排查建议。",
		nodeInfo, ev.ServiceName, ev.Env, ev.EventType, ev.Reason, ev.RestartCount, ev.RestartLimit,
		ev.MetricsSnapshotJSON, ev.LogSnapshot, ev.LastCmdOutput,
	)

	diagCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	msg, err := c.callCompletions(diagCtx, []ChatMessage{
		{Role: "system", Content: "你是资深 SRE 故障分析专家，请结合日志和系统负载直接给出根因判断和排查步骤。"},
		{Role: "user", Content: prompt},
	}, nil)
	if err != nil {
		log.Printf("[ai] auto diagnose failed for event %s", ev.EventID)
		return ""
	}
	if err := c.repo.UpdateHealEventAIDiagnosis(diagCtx, ev.EventID, msg.Content); err != nil {
		log.Printf("[ai] save diagnosis failed for event %s", ev.EventID)
	} else {
		success = true
	}
	return msg.Content
}

func (c *LLMClient) callCompletions(ctx context.Context, messages []ChatMessage, tools []map[string]any) (*ChatMessage, error) {
	ctx, span := telemetry.StartSpan(ctx, "talos-server/ai", "gen_ai.chat", telemetry.SpanKindClient,
		telemetry.Str(telemetry.AttrGenAISystem, "openai_compatible"),
		telemetry.Str(telemetry.AttrGenAIOperationName, "chat"),
		telemetry.Str(telemetry.AttrGenAIRequestModel, c.cfg.Model),
		telemetry.Int("gen_ai.tool.count", len(tools)),
	)
	defer span.End()

	endpoint := strings.TrimRight(c.cfg.BaseURL, "/") + "/chat/completions"
	reqBody := map[string]any{
		"model":    c.cfg.Model,
		"messages": messages,
	}
	if len(tools) > 0 {
		reqBody["tools"] = tools
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		span.SetStatus(telemetry.StatusError, err.Error())
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		span.SetStatus(telemetry.StatusError, err.Error())
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	telemetry.InjectHTTPHeaders(ctx, req.Header)

	start := time.Now()
	resp, err := c.http.Do(req)
	if err != nil {
		span.SetStatus(telemetry.StatusError, err.Error())
		return nil, fmt.Errorf("request llm: %w", err)
	}
	defer resp.Body.Close()
	span.SetAttributes(telemetry.Int("http.response.status_code", resp.StatusCode))

	body, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		span.SetStatus(telemetry.StatusError, err.Error())
		return nil, fmt.Errorf("read llm response: %w", err)
	}
	if resp.StatusCode >= 300 {
		span.SetStatus(telemetry.StatusError, fmt.Sprintf("HTTP %d", resp.StatusCode))
		return nil, fmt.Errorf("llm status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		Model   string `json:"model"`
		Choices []struct {
			Message ChatMessage `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		span.SetStatus(telemetry.StatusError, err.Error())
		return nil, fmt.Errorf("decode llm response: %w", err)
	}
	if len(parsed.Choices) == 0 {
		span.SetStatus(telemetry.StatusError, "empty choices")
		return nil, fmt.Errorf("llm returned empty choices")
	}
	if parsed.Model != "" {
		span.SetAttributes(telemetry.Str(telemetry.AttrGenAIResponseModel, parsed.Model))
	}
	if parsed.Usage.PromptTokens > 0 {
		span.SetAttributes(telemetry.Int(telemetry.AttrGenAIInputTokens, parsed.Usage.PromptTokens))
	}
	if parsed.Usage.CompletionTokens > 0 {
		span.SetAttributes(telemetry.Int(telemetry.AttrGenAIOutputTokens, parsed.Usage.CompletionTokens))
	}
	span.SetAttributes(telemetry.Float(telemetry.AttrGenAITTFT, time.Since(start).Seconds()))
	span.SetStatus(telemetry.StatusOK, "")
	if tid := telemetry.TraceIDFromContext(ctx); tid != "" {
		log.Printf(`{"component":"talos-ai","event":"llm_chat_complete","trace_id":%q,"span_id":%q,"model":%q,"input_tokens":%d,"output_tokens":%d,"latency_ms":%d}`,
			tid, telemetry.SpanIDFromContext(ctx), c.cfg.Model, parsed.Usage.PromptTokens, parsed.Usage.CompletionTokens, time.Since(start).Milliseconds())
	}
	msg := parsed.Choices[0].Message
	return &msg, nil
}
