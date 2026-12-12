package notifier

import (
	"Talos/conf"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Message represents an alert notification payload.
type Message struct {
	DedupeKey   string
	IncidentKey string // optional logical incident key pairing warning/critical alerts with recovery (falls back to DedupeKey)
	Title       string
	Content     string
	Severity    string // info, warning, critical, recovery
	NodeID      string
	Host        string
	Service     string
	Env         string
	Owner       string
	EventType   string
	AIDiagnosis string
	MailTo      string
	Metadata    map[string]any
}

// Notifier dispatches notifications to Webhook, DingTalk gateway, and/or Mail API with alert suppression.
type Notifier struct {
	cfg             conf.AlertConf
	client          *http.Client
	mu              sync.Mutex
	suppressSeconds int
	lastSent        map[string]time.Time
	active          map[string]bool
}

// New creates a Notifier instance.
func New(cfg conf.AlertConf) *Notifier {
	suppress := cfg.SuppressSeconds
	if suppress < 0 {
		suppress = 0
	}
	return &Notifier{
		cfg: cfg,
		client: &http.Client{
			Timeout: 8 * time.Second,
		},
		suppressSeconds: suppress,
		lastSent:        make(map[string]time.Time),
		active:          make(map[string]bool),
	}
}

// SetSuppressSeconds updates the runtime alert suppression cooldown window in seconds.
func (n *Notifier) SetSuppressSeconds(sec int) {
	if sec < 0 {
		sec = 0
	}
	n.mu.Lock()
	n.suppressSeconds = sec
	n.mu.Unlock()
}

// SuppressSeconds returns the current runtime alert suppression cooldown window in seconds.
func (n *Notifier) SuppressSeconds() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.suppressSeconds
}

// ClearIncident clears active-alert tracking for an exact incident key.
func (n *Notifier) ClearIncident(incidentKey string) {
	key := strings.TrimSpace(incidentKey)
	if key == "" {
		return
	}
	n.mu.Lock()
	delete(n.active, key)
	n.mu.Unlock()
}

// ClearIncidentPrefix clears active-alert tracking for all incident keys matching prefix.
func (n *Notifier) ClearIncidentPrefix(prefix string) {
	if prefix == "" {
		return
	}
	n.mu.Lock()
	for k := range n.active {
		if strings.HasPrefix(k, prefix) {
			delete(n.active, k)
		}
	}
	n.mu.Unlock()
}

// ClearIncidentSuffix clears active-alert tracking for all incident keys matching prefix and suffix.
func (n *Notifier) ClearIncidentMatching(prefix, suffix string) {
	n.mu.Lock()
	for k := range n.active {
		if (prefix == "" || strings.HasPrefix(k, prefix)) && (suffix == "" || strings.HasSuffix(k, suffix)) {
			delete(n.active, k)
		}
	}
	n.mu.Unlock()
}

// Reserve atomically evaluates alert enablement, cooldown suppression, and active-incident pairing.
// Returning true reserves delivery (callers should follow up with Dispatch); returning false drops
// the message (disabled, suppressed within cooldown, or an orphan recovery with no active alert).
func (n *Notifier) Reserve(msg Message) bool {
	if !n.cfg.Enabled {
		return false
	}
	incidentKey := strings.TrimSpace(msg.IncidentKey)
	if incidentKey == "" {
		incidentKey = strings.TrimSpace(msg.DedupeKey)
	}
	isRecovery := strings.EqualFold(strings.TrimSpace(msg.Severity), "recovery")

	n.mu.Lock()
	defer n.mu.Unlock()

	if isRecovery {
		if incidentKey != "" {
			if !n.active[incidentKey] {
				return false
			}
			delete(n.active, incidentKey)
		}
		return true
	}

	if msg.DedupeKey != "" && n.suppressSeconds > 0 {
		now := time.Now()
		if prev, ok := n.lastSent[msg.DedupeKey]; ok && now.Sub(prev) < time.Duration(n.suppressSeconds)*time.Second {
			return false
		}
		n.lastSent[msg.DedupeKey] = now
	}
	if incidentKey != "" {
		n.active[incidentKey] = true
	}
	return true
}

// HasChannel indicates whether this alert has a configured destination.
func (n *Notifier) HasChannel(msg Message) bool {
	return n.cfg.Enabled && (strings.TrimSpace(n.cfg.WebhookURL) != "" || (strings.TrimSpace(n.cfg.DingTalkAPI) != "" && strings.TrimSpace(n.cfg.DingTalkRobot) != "") || (strings.TrimSpace(n.cfg.MailAPI) != "" && (strings.TrimSpace(msg.MailTo) != "" || strings.TrimSpace(n.cfg.MaintainRecipient) != "")))
}

// Dispatch delivers an already-reserved notification to all configured channels.
func (n *Notifier) Dispatch(ctx context.Context, msg Message) error {
	if !n.cfg.Enabled {
		return nil
	}

	var errs []string
	if strings.TrimSpace(n.cfg.WebhookURL) != "" {
		if err := n.sendWebhook(ctx, msg); err != nil {
			errs = append(errs, fmt.Sprintf("webhook: %v", err))
		}
	}
	if strings.TrimSpace(n.cfg.DingTalkAPI) != "" && strings.TrimSpace(n.cfg.DingTalkRobot) != "" {
		if err := n.sendDingTalkGateway(ctx, msg); err != nil {
			errs = append(errs, fmt.Sprintf("dingtalk: %v", err))
		}
	}
	if strings.TrimSpace(n.cfg.MailAPI) != "" {
		recipient := strings.TrimSpace(msg.MailTo)
		if recipient == "" {
			recipient = strings.TrimSpace(n.cfg.MaintainRecipient)
		}
		if recipient != "" {
			if err := n.sendMail(ctx, msg, recipient); err != nil {
				errs = append(errs, fmt.Sprintf("mail: %v", err))
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// Notify sends a notification unless disabled, suppressed within cooldown, or an orphan recovery.
func (n *Notifier) Notify(ctx context.Context, msg Message) error {
	if !n.Reserve(msg) {
		return nil
	}
	return n.Dispatch(ctx, msg)
}

func (n *Notifier) postJSON(ctx context.Context, targetURL string, headers map[string]string, body any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 300 {
		snippet := strings.TrimSpace(string(respBody))
		if snippet != "" {
			return fmt.Errorf("status %d: %s", resp.StatusCode, snippet)
		}
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

func severityBadge(severity string) string {
	switch strings.ToLower(strings.TrimSpace(severity)) {
	case "recovery":
		return "🟢 服务恢复"
	case "critical":
		return "🔴 自愈耗尽"
	case "warning":
		return "🟠 服务异常"
	default:
		return "🔵 系统通知"
	}
}

func formatMessageMetadata(msg Message) (hostLabel, serviceLabel, ownerLabel string) {
	hostLabel = strings.TrimSpace(msg.Host)
	if hostLabel == "" {
		hostLabel = strings.TrimSpace(msg.NodeID)
	}
	serviceLabel = strings.TrimSpace(msg.Service)
	if env := strings.TrimSpace(msg.Env); env != "" && serviceLabel != "" {
		serviceLabel = fmt.Sprintf("%s (%s)", serviceLabel, env)
	}
	ownerLabel = strings.TrimSpace(msg.Owner)
	return hostLabel, serviceLabel, ownerLabel
}

func (n *Notifier) sendWebhook(ctx context.Context, msg Message) error {
	var body any
	urlLower := strings.ToLower(n.cfg.WebhookURL)
	text := fmt.Sprintf("[%s] %s\n%s", strings.ToUpper(msg.Severity), msg.Title, msg.Content)
	if diag := strings.TrimSpace(msg.AIDiagnosis); diag != "" {
		text += "\n\nAI 根因诊断:\n" + diag
	}
	switch {
	case strings.Contains(urlLower, "feishu") || strings.Contains(urlLower, "larksuite"):
		body = map[string]any{
			"msg_type": "text",
			"content":  map[string]string{"text": text},
		}
	case strings.Contains(urlLower, "dingtalk") || strings.Contains(urlLower, "qyapi.weixin"):
		body = map[string]any{
			"msgtype": "text",
			"text":    map[string]string{"content": text},
		}
	default:
		body = map[string]any{
			"title":        msg.Title,
			"content":      msg.Content,
			"severity":     msg.Severity,
			"node_id":      msg.NodeID,
			"host":         msg.Host,
			"service":      msg.Service,
			"env":          msg.Env,
			"owner":        msg.Owner,
			"event_type":   msg.EventType,
			"ai_diagnosis": msg.AIDiagnosis,
			"metadata":     msg.Metadata,
			"sent_at":      time.Now().Format(time.RFC3339),
		}
	}

	return n.postJSON(ctx, n.cfg.WebhookURL, nil, body)
}

func (n *Notifier) sendDingTalkGateway(ctx context.Context, msg Message) error {
	badge := severityBadge(msg.Severity)
	hostLabel, serviceLabel, ownerLabel := formatMessageMetadata(msg)
	var md strings.Builder
	md.WriteString(fmt.Sprintf("### %s | %s\n\n", badge, msg.Title))
	if hostLabel != "" {
		md.WriteString(fmt.Sprintf("- **节点**: %s\n", hostLabel))
	}
	if serviceLabel != "" {
		md.WriteString(fmt.Sprintf("- **服务**: %s\n", serviceLabel))
	}
	if ownerLabel != "" {
		md.WriteString(fmt.Sprintf("- **负责人**: %s\n", ownerLabel))
	}
	if et := strings.TrimSpace(msg.EventType); et != "" {
		md.WriteString(fmt.Sprintf("- **事件**: `%s`\n", et))
	}
	md.WriteString(fmt.Sprintf("- **时间**: %s\n", time.Now().Format("2006-01-02 15:04:05")))
	if content := strings.TrimSpace(msg.Content); content != "" {
		md.WriteString(fmt.Sprintf("\n**详情**:\n\n> %s\n", strings.ReplaceAll(content, "\n", "\n> ")))
	}
	if diag := strings.TrimSpace(msg.AIDiagnosis); diag != "" {
		md.WriteString(fmt.Sprintf("\n**🤖 AI 根因诊断**:\n\n%s\n", diag))
	}

	token := strings.TrimSpace(n.cfg.DingTalkToken)
	if token == "" {
		token = strings.TrimSpace(n.cfg.MailToken)
	}
	body := map[string]any{
		"mode": "",
		"query": map[string]any{
			"robot":   strings.TrimSpace(n.cfg.DingTalkRobot),
			"msgtype": "markdown",
			"markdown": map[string]string{
				"title": msg.Title,
				"text":  md.String(),
			},
			"at": map[string]any{
				"atMobiles": []string{},
				"atUserIds": []string{},
				"isAtAll":   false,
			},
		},
	}
	return n.postJSON(ctx, n.cfg.DingTalkAPI, map[string]string{"token": token}, body)
}

func (n *Notifier) sendMail(ctx context.Context, msg Message, to string) error {
	statusColor := "#dc2626"
	if strings.EqualFold(strings.TrimSpace(msg.Severity), "recovery") {
		statusColor = "#16a34a"
	} else if strings.EqualFold(strings.TrimSpace(msg.Severity), "info") {
		statusColor = "#2563eb"
	}
	badge := severityBadge(msg.Severity)
	hostLabel, serviceLabel, ownerLabel := formatMessageMetadata(msg)
	if ownerLabel == "" {
		ownerLabel = "未指定"
	}

	var hb strings.Builder
	hb.WriteString(`<div style="font-family:sans-serif;line-height:1.6;">`)
	hb.WriteString(fmt.Sprintf(`<div><strong>状态:</strong> <span style="color:%s;font-weight:bold;">%s</span></div>`, statusColor, html.EscapeString(badge)))
	hb.WriteString(fmt.Sprintf(`<div><strong>标题:</strong> %s</div>`, html.EscapeString(msg.Title)))
	if ownerLabel != "" {
		hb.WriteString(fmt.Sprintf(`<div><strong>负责人:</strong> %s</div>`, html.EscapeString(ownerLabel)))
	}
	if serviceLabel != "" {
		hb.WriteString(fmt.Sprintf(`<div><strong>服务:</strong> %s</div>`, html.EscapeString(serviceLabel)))
	}
	if hostLabel != "" {
		hb.WriteString(fmt.Sprintf(`<div><strong>节点:</strong> %s</div>`, html.EscapeString(hostLabel)))
	}
	hb.WriteString(fmt.Sprintf(`<div><strong>时间:</strong> %s</div>`, time.Now().Format("2006-01-02 15:04:05")))
	hb.WriteString(fmt.Sprintf(`<div><strong>详情:</strong><pre style="background:#f8fafc;padding:10px;border-radius:4px;">%s</pre></div>`, html.EscapeString(msg.Content)))
	if diag := strings.TrimSpace(msg.AIDiagnosis); diag != "" {
		hb.WriteString(fmt.Sprintf(`<div><strong>AI 根因诊断:</strong><pre style="background:#eff6ff;padding:10px;border-radius:4px;">%s</pre></div>`, html.EscapeString(diag)))
	}
	hb.WriteString(`</div>`)

	info := map[string]any{
		"mode": "",
		"query": map[string]string{
			"sender":  n.cfg.MailSender,
			"msgtype": "html",
			"subject": msg.Title,
			"content": hb.String(),
			"to":      to,
		},
	}
	return n.postJSON(ctx, n.cfg.MailAPI, map[string]string{"token": strings.TrimSpace(n.cfg.MailToken)}, info)
}
