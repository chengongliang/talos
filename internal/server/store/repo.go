package store

import (
	"Talos/conf"
	"Talos/internal/pkg/tz"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

var allowedServiceSearchCols = map[string]string{
	"name":       "name",
	"module":     "name",
	"env":        "env",
	"owner":      "owner",
	"check_type": "check_type",
}

// Repo encapsulates parameterized database operations via GORM.
type Repo struct {
	db *gorm.DB
}

// Open initializes the configured database backend and migrates schemas.
func Open(cfg conf.DatabaseConf) (*Repo, error) {
	var (
		db  *gorm.DB
		err error
	)
	cst := tz.EnsureUTC8()
	gormCfg := &gorm.Config{
		Logger:  logger.Default.LogMode(logger.Silent),
		NowFunc: func() time.Time { return time.Now().In(cst) },
	}

	driver := strings.ToLower(strings.TrimSpace(cfg.Driver))
	if driver == "" {
		driver = "sqlite"
	}

	switch driver {
	case "sqlite":
		dsn := strings.TrimSpace(cfg.DSN)
		if dsn == "" {
			dsn = "data/talos.db"
		}
		if dsn != ":memory:" && !strings.HasPrefix(dsn, "file:") {
			dir := filepath.Dir(dsn)
			if dir != "." && dir != "" {
				if mkErr := os.MkdirAll(dir, 0755); mkErr != nil {
					return nil, fmt.Errorf("create sqlite dir: %w", mkErr)
				}
			}
		}
		db, err = gorm.Open(sqlite.Open(dsn), gormCfg)
		if err != nil {
			return nil, fmt.Errorf("open sqlite %q: %w", dsn, err)
		}
		sqlDB, sqlErr := db.DB()
		if sqlErr == nil {
			sqlDB.SetMaxOpenConns(1)
			_, _ = sqlDB.Exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;")
		}
	case "mysql":
		dsn := strings.TrimSpace(cfg.DSN)
		if dsn == "" {
			dsn = fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Asia%%2FShanghai",
				cfg.User, cfg.Password, cfg.Host, cfg.Port, cfg.DB)
		} else {
			dsn = tz.EnsureMySQLDSNUTC8(dsn)
		}
		db, err = gorm.Open(mysql.Open(dsn), gormCfg)
		if err != nil {
			return nil, fmt.Errorf("open mysql: %w", err)
		}
		if sqlDB, sqlErr := db.DB(); sqlErr == nil {
			sqlDB.SetMaxOpenConns(32)
			sqlDB.SetMaxIdleConns(8)
			sqlDB.SetConnMaxLifetime(30 * time.Minute)
		}
	default:
		return nil, fmt.Errorf("unsupported database driver %q", cfg.Driver)
	}

	if err := db.AutoMigrate(
		&Node{},
		&NodeMetric{},
		&Service{},
		&ServiceBinding{},
		&HealEvent{},
		&TaskExecution{},
		&AuditLog{},
		&SystemSetting{},
	); err != nil {
		return nil, fmt.Errorf("auto migrate: %w", err)
	}

	return &Repo{db: db}, nil
}

// Close closes the underlying SQL database pool.
func (r *Repo) Close() error {
	sqlDB, err := r.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

// NodeFilter filters node list queries.
type NodeFilter struct {
	OnlineOnly bool
	Keyword    string
	LabelKey   string
	LabelValue string
	Page       int
	PageSize   int
}

// UpsertNodeRegistration creates or updates a node record upon agent registration.
func (r *Repo) UpsertNodeRegistration(ctx context.Context, node *Node) error {
	now := tz.Now()
	node.Online = true
	node.LastSeenAt = now
	if node.MetricsAlertEnabled == nil {
		node.MetricsAlertEnabled = BoolPtr(true)
	}
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"hostname", "primary_ip", "all_ips_json", "os", "platform", "arch",
			"kernel_version", "cpu_model", "cpu_cores", "mem_total_bytes",
			"disks_json", "listening_ports_json", "labels_json", "agent_version",
			"online", "last_seen_at", "updated_at",
		}),
	}).Create(node).Error
}

// UpdateNodeHeartbeat updates node online status, timestamp, latest metrics snapshot, and optional port list.
func (r *Repo) UpdateNodeHeartbeat(ctx context.Context, nodeID string, metricsJSON string, portsJSON string) error {
	updates := map[string]any{
		"online":            true,
		"last_seen_at":      tz.Now(),
		"last_metrics_json": metricsJSON,
	}
	if portsJSON != "" {
		updates["listening_ports_json"] = portsJSON
	}
	return r.db.WithContext(ctx).Model(&Node{}).Where("id = ?", nodeID).Updates(updates).Error
}

// SetNodeMaintainMode updates persisted maintenance state on a node.
func (r *Repo) SetNodeMaintainMode(ctx context.Context, nodeID string, maintain bool) error {
	return r.db.WithContext(ctx).Model(&Node{}).Where("id = ?", nodeID).Update("maintain_mode", maintain).Error
}

// SetNodeMetricsAlertEnabled updates persisted host metric alerting state on a node (online or offline).
func (r *Repo) SetNodeMetricsAlertEnabled(ctx context.Context, nodeID string, enabled bool) (*Node, error) {
	var existing Node
	if err := r.db.WithContext(ctx).Where("id = ?", nodeID).First(&existing).Error; err != nil {
		return nil, err
	}
	if err := r.db.WithContext(ctx).Model(&Node{}).Where("id = ?", nodeID).Updates(map[string]any{
		"metrics_alert_enabled": enabled,
		"updated_at":            tz.Now(),
	}).Error; err != nil {
		return nil, err
	}
	return r.GetNode(ctx, nodeID)
}

// ListMetricsAlertDisabledNodeIDs returns node IDs that have host metric alerting disabled.
func (r *Repo) ListMetricsAlertDisabledNodeIDs(ctx context.Context) ([]string, error) {
	var ids []string
	err := r.db.WithContext(ctx).Model(&Node{}).Where("metrics_alert_enabled = ?", false).Pluck("id", &ids).Error
	return ids, err
}

// MarkStaleNodesOffline sets online=false for nodes whose last_seen_at exceeds cutoff
// (excluding any node IDs known to have a fresh active in-memory session) and returns affected IDs.
func (r *Repo) MarkStaleNodesOffline(ctx context.Context, cutoff time.Time, excludeIDs ...string) ([]string, error) {
	q := r.db.WithContext(ctx).
		Select("id").
		Where("online = ? AND last_seen_at < ?", true, cutoff)
	if len(excludeIDs) > 0 {
		q = q.Where("id NOT IN ?", excludeIDs)
	}
	var stale []Node
	if err := q.Find(&stale).Error; err != nil {
		return nil, err
	}
	if len(stale) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(stale))
	for _, n := range stale {
		ids = append(ids, n.ID)
	}
	res := r.db.WithContext(ctx).
		Model(&Node{}).
		Where("id IN ? AND online = ? AND last_seen_at < ?", ids, true, cutoff).
		Update("online", false)
	if res.Error != nil {
		return nil, res.Error
	}
	if res.RowsAffected == 0 {
		return nil, nil
	}
	if int(res.RowsAffected) < len(ids) {
		var confirmed []string
		if err := r.db.WithContext(ctx).
			Model(&Node{}).
			Where("id IN ? AND online = ?", ids, false).
			Pluck("id", &confirmed).Error; err != nil {
			return nil, err
		}
		return confirmed, nil
	}
	return ids, nil
}

// GetNode fetches a single node by ID.
func (r *Repo) GetNode(ctx context.Context, nodeID string) (*Node, error) {
	var n Node
	err := r.db.WithContext(ctx).Where("id = ?", nodeID).First(&n).Error
	if err != nil {
		return nil, err
	}
	normalizeNode(&n)
	return &n, nil
}

// ListNodes returns paginated nodes matching filter criteria.
func (r *Repo) ListNodes(ctx context.Context, filter NodeFilter) ([]Node, int64, error) {
	q := r.db.WithContext(ctx).Model(&Node{})
	if filter.OnlineOnly {
		q = q.Where("online = ?", true)
	}
	if kw := strings.TrimSpace(filter.Keyword); kw != "" {
		like := "%" + kw + "%"
		q = q.Where("id LIKE ? OR hostname LIKE ? OR primary_ip LIKE ? OR labels_json LIKE ?", like, like, like, like)
	}
	if filter.LabelKey != "" {
		pattern := fmt.Sprintf(`%%"%s":"%s"%%`, filter.LabelKey, filter.LabelValue)
		q = q.Where("labels_json LIKE ?", pattern)
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	q = applyPagination(q, filter.Page, filter.PageSize)
	var nodes []Node
	if err := q.Order("online DESC, updated_at DESC").Find(&nodes).Error; err != nil {
		return nil, 0, err
	}
	for i := range nodes {
		normalizeNode(&nodes[i])
	}
	return nodes, total, nil
}

// SaveNodeMetric stores a time-series metric row.
func (r *Repo) SaveNodeMetric(ctx context.Context, m *NodeMetric) error {
	if !m.CreatedAt.IsZero() {
		m.CreatedAt = tz.InUTC8(m.CreatedAt)
	}
	return r.db.WithContext(ctx).Create(m).Error
}

// ListNodeMetrics fetches historical metrics for a node.
func (r *Repo) ListNodeMetrics(ctx context.Context, nodeID string, since time.Time, limit int) ([]NodeMetric, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	q := r.db.WithContext(ctx).Model(&NodeMetric{}).Where("node_id = ?", nodeID)
	if !since.IsZero() {
		q = q.Where("created_at >= ?", since)
	}
	var out []NodeMetric
	if err := q.Order("created_at DESC").Limit(limit).Find(&out).Error; err != nil {
		return nil, err
	}
	for i := range out {
		normalizeNodeMetric(&out[i])
	}
	return out, nil
}

// PurgeOldMetrics removes time-series metric records older than cutoff.
func (r *Repo) PurgeOldMetrics(ctx context.Context, cutoff time.Time) (int64, error) {
	res := r.db.WithContext(ctx).Where("created_at < ?", cutoff).Delete(&NodeMetric{})
	return res.RowsAffected, res.Error
}

// SaveService creates or updates a service definition.
func (r *Repo) SaveService(ctx context.Context, svc *Service) error {
	if svc.CheckType == "" {
		svc.CheckType = "process"
	}
	if svc.ProcNum <= 0 {
		svc.ProcNum = 1
	}
	if svc.RestartLimit <= 0 {
		svc.RestartLimit = 3
	}
	if svc.CheckIntervalSec <= 0 {
		svc.CheckIntervalSec = 10
	}
	if svc.CooldownSec <= 0 {
		svc.CooldownSec = 5
	}
	if svc.HTTPTimeoutSec <= 0 {
		svc.HTTPTimeoutSec = 5
	}
	if svc.ID == 0 {
		if svc.Enabled == nil {
			svc.Enabled = BoolPtr(true)
		}
		if err := r.db.WithContext(ctx).Create(svc).Error; err != nil {
			return err
		}
		normalizeService(svc)
		return nil
	}

	var existing Service
	if err := r.db.WithContext(ctx).Where("id = ?", svc.ID).First(&existing).Error; err != nil {
		return err
	}
	if svc.Enabled == nil {
		svc.Enabled = BoolPtr(existing.IsEnabled())
	}
	if svc.CreatedAt.IsZero() && !existing.CreatedAt.IsZero() {
		svc.CreatedAt = existing.CreatedAt
	}
	if err := r.db.WithContext(ctx).Save(svc).Error; err != nil {
		return err
	}
	normalizeService(svc)
	return nil
}

// SetServiceEnabled updates only the monitoring enabled toggle for a service and returns the refreshed record.
func (r *Repo) SetServiceEnabled(ctx context.Context, id uint64, enabled bool) (*Service, error) {
	var existing Service
	if err := r.db.WithContext(ctx).Where("id = ?", id).First(&existing).Error; err != nil {
		return nil, err
	}
	if err := r.db.WithContext(ctx).Model(&Service{}).Where("id = ?", id).Updates(map[string]any{
		"enabled":    enabled,
		"updated_at": tz.Now(),
	}).Error; err != nil {
		return nil, err
	}
	return r.GetService(ctx, id)
}

// GetService fetches one service by ID.
func (r *Repo) GetService(ctx context.Context, id uint64) (*Service, error) {
	var svc Service
	if err := r.db.WithContext(ctx).Where("id = ?", id).First(&svc).Error; err != nil {
		return nil, err
	}
	normalizeService(&svc)
	return &svc, nil
}

// DeleteService removes a service and all its node bindings, returning previously bound node IDs.
func (r *Repo) DeleteService(ctx context.Context, id uint64) ([]string, error) {
	var affected []string
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&ServiceBinding{}).Where("service_id = ?", id).Pluck("node_id", &affected).Error; err != nil {
			return err
		}
		if err := tx.Where("service_id = ?", id).Delete(&ServiceBinding{}).Error; err != nil {
			return err
		}
		res := tx.Where("id = ?", id).Delete(&Service{})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}
		return nil
	})
	return affected, err
}

// ListServices performs parameterized, SQL-injection-safe pagination and optional field/enabled filtering.
func (r *Repo) ListServices(ctx context.Context, page, pageSize int, searchField, keyword string, enabled *bool) ([]Service, int64, error) {
	q := r.db.WithContext(ctx).Model(&Service{})
	if enabled != nil {
		q = q.Where("enabled = ?", *enabled)
	}
	kw := strings.TrimSpace(keyword)
	if kw != "" {
		field := strings.TrimSpace(strings.ToLower(searchField))
		if field == "" {
			like := "%" + kw + "%"
			q = q.Where("name LIKE ? OR env LIKE ? OR owner LIKE ?", like, like, like)
		} else {
			col, ok := allowedServiceSearchCols[field]
			if !ok {
				return nil, 0, fmt.Errorf("unsupported search field %q", searchField)
			}
			q = q.Where(col+" LIKE ?", "%"+kw+"%")
		}
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	q = applyPagination(q, page, pageSize)
	var list []Service
	if err := q.Order("id DESC").Find(&list).Error; err != nil {
		return nil, 0, err
	}
	for i := range list {
		normalizeService(&list[i])
	}
	return list, total, nil
}

// GetServiceBindings returns node IDs bound to a service.
func (r *Repo) GetServiceBindings(ctx context.Context, serviceID uint64) ([]string, error) {
	var nodeIDs []string
	err := r.db.WithContext(ctx).Model(&ServiceBinding{}).Where("service_id = ?", serviceID).Pluck("node_id", &nodeIDs).Error
	return nodeIDs, err
}

// ReplaceServiceBindings atomically replaces a service's bound node IDs (supporting unbinding all/partial)
// and returns all affected node IDs (previous union new) so agents can be synced.
func (r *Repo) ReplaceServiceBindings(ctx context.Context, serviceID uint64, nodeIDs []string) ([]string, error) {
	var svc Service
	if err := r.db.WithContext(ctx).Where("id = ?", serviceID).First(&svc).Error; err != nil {
		return nil, err
	}

	desiredSet := make(map[string]struct{}, len(nodeIDs))
	desired := make([]string, 0, len(nodeIDs))
	for _, raw := range nodeIDs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, ok := desiredSet[trimmed]; !ok {
			desiredSet[trimmed] = struct{}{}
			desired = append(desired, trimmed)
		}
	}

	affectedSet := make(map[string]struct{})
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing []string
		if err := tx.Model(&ServiceBinding{}).Where("service_id = ?", serviceID).Pluck("node_id", &existing).Error; err != nil {
			return err
		}
		for _, id := range existing {
			affectedSet[id] = struct{}{}
		}
		for _, id := range desired {
			affectedSet[id] = struct{}{}
		}

		if err := tx.Where("service_id = ?", serviceID).Delete(&ServiceBinding{}).Error; err != nil {
			return err
		}
		if len(desired) > 0 {
			rows := make([]ServiceBinding, 0, len(desired))
			for _, id := range desired {
				rows = append(rows, ServiceBinding{
					ServiceID: serviceID,
					NodeID:    id,
				})
			}
			if err := tx.Create(&rows).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	affected := make([]string, 0, len(affectedSet))
	for id := range affectedSet {
		affected = append(affected, id)
	}
	return affected, nil
}

// GetServicesForNode resolves all enabled services bound to either nodeID or primaryIP.
func (r *Repo) GetServicesForNode(ctx context.Context, nodeID, primaryIP string) ([]Service, error) {
	return r.getServicesForNode(ctx, nodeID, primaryIP, true)
}

// GetBoundServicesForNode resolves all services (enabled or disabled) bound to either nodeID or primaryIP.
func (r *Repo) GetBoundServicesForNode(ctx context.Context, nodeID, primaryIP string) ([]Service, error) {
	return r.getServicesForNode(ctx, nodeID, primaryIP, false)
}

func (r *Repo) getServicesForNode(ctx context.Context, nodeID, primaryIP string, enabledOnly bool) ([]Service, error) {
	keys := make([]string, 0, 2)
	if nodeID != "" {
		keys = append(keys, nodeID)
	}
	if primaryIP != "" && primaryIP != nodeID {
		keys = append(keys, primaryIP)
	}
	if len(keys) == 0 {
		return nil, nil
	}
	var serviceIDs []uint64
	if err := r.db.WithContext(ctx).
		Model(&ServiceBinding{}).
		Distinct("service_id").
		Where("node_id IN ?", keys).
		Pluck("service_id", &serviceIDs).Error; err != nil {
		return nil, err
	}
	if len(serviceIDs) == 0 {
		return []Service{}, nil
	}
	q := r.db.WithContext(ctx).Where("id IN ?", serviceIDs)
	if enabledOnly {
		q = q.Where("enabled = ?", true)
	}
	var services []Service
	if err := q.Order("id ASC").Find(&services).Error; err != nil {
		return nil, err
	}
	for i := range services {
		normalizeService(&services[i])
	}
	return services, nil
}

// ListAllServices returns all supervised service definitions without pagination cap.
func (r *Repo) ListAllServices(ctx context.Context) ([]Service, error) {
	var services []Service
	if err := r.db.WithContext(ctx).Order("id ASC").Find(&services).Error; err != nil {
		return nil, err
	}
	for i := range services {
		normalizeService(&services[i])
	}
	return services, nil
}

// CreateHealEvent persists a self-healing event.
func (r *Repo) CreateHealEvent(ctx context.Context, ev *HealEvent) error {
	ev.DownAt = tz.InUTC8(ev.DownAt)
	ev.RecoveredAt = tz.PtrInUTC8(ev.RecoveredAt)
	ev.CreatedAt = tz.InUTC8(ev.CreatedAt)
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(ev).Error
}

// UpdateHealEventAIDiagnosis saves AI root-cause analysis on an existing HealEvent.
func (r *Repo) UpdateHealEventAIDiagnosis(ctx context.Context, eventID, diagnosis string) error {
	return r.db.WithContext(ctx).Model(&HealEvent{}).Where("event_id = ?", eventID).Update("ai_diagnosis", diagnosis).Error
}

// ListHealEvents queries heal events by optional nodeID, serviceName, and pagination.
func (r *Repo) ListHealEvents(ctx context.Context, nodeID, serviceName string, page, pageSize int) ([]HealEvent, int64, error) {
	q := r.db.WithContext(ctx).Model(&HealEvent{})
	if nodeID != "" {
		q = q.Where("node_id = ?", nodeID)
	}
	if serviceName != "" {
		q = q.Where("service_name = ?", serviceName)
	}
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	q = applyPagination(q, page, pageSize)
	var list []HealEvent
	if err := q.Order("id DESC").Find(&list).Error; err != nil {
		return nil, 0, err
	}
	for i := range list {
		normalizeHealEvent(&list[i])
	}
	return list, total, nil
}

// CreateTaskExecution creates a new TaskExecution record.
func (r *Repo) CreateTaskExecution(ctx context.Context, task *TaskExecution) error {
	task.StartedAt = tz.PtrInUTC8(task.StartedAt)
	task.FinishedAt = tz.PtrInUTC8(task.FinishedAt)
	task.CreatedAt = tz.InUTC8(task.CreatedAt)
	return r.db.WithContext(ctx).Create(task).Error
}

// UpdateTaskStarted marks a task as running.
func (r *Repo) UpdateTaskStarted(ctx context.Context, taskID string, startedAt time.Time) error {
	return r.db.WithContext(ctx).Model(&TaskExecution{}).Where("task_id = ?", taskID).Updates(map[string]any{
		"status":     "running",
		"started_at": tz.InUTC8(startedAt),
	}).Error
}

// FinalizeTaskExecution saves final task status, exit code, collected output, and duration.
func (r *Repo) FinalizeTaskExecution(ctx context.Context, taskID, status string, exitCode int32, output string, truncated bool, durationMs int64, finishedAt time.Time) error {
	return r.db.WithContext(ctx).Model(&TaskExecution{}).Where("task_id = ?", taskID).Updates(map[string]any{
		"status":      status,
		"exit_code":   exitCode,
		"output":      output,
		"truncated":   truncated,
		"duration_ms": durationMs,
		"finished_at": tz.InUTC8(finishedAt),
	}).Error
}

// GetTaskExecution fetches one task by task_id.
func (r *Repo) GetTaskExecution(ctx context.Context, taskID string) (*TaskExecution, error) {
	var t TaskExecution
	if err := r.db.WithContext(ctx).Where("task_id = ?", taskID).First(&t).Error; err != nil {
		return nil, err
	}
	normalizeTaskExecution(&t)
	return &t, nil
}

// ListTaskExecutions lists historical remote tasks.
func (r *Repo) ListTaskExecutions(ctx context.Context, nodeID string, page, pageSize int) ([]TaskExecution, int64, error) {
	q := r.db.WithContext(ctx).Model(&TaskExecution{})
	if nodeID != "" {
		q = q.Where("node_id = ?", nodeID)
	}
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	q = applyPagination(q, page, pageSize)
	var list []TaskExecution
	if err := q.Order("id DESC").Find(&list).Error; err != nil {
		return nil, 0, err
	}
	for i := range list {
		normalizeTaskExecution(&list[i])
	}
	return list, total, nil
}

// CreateAuditLog records an audit trail entry.
func (r *Repo) CreateAuditLog(ctx context.Context, entry *AuditLog) error {
	entry.CreatedAt = tz.InUTC8(entry.CreatedAt)
	return r.db.WithContext(ctx).Create(entry).Error
}

// ListAuditLogs lists security & command audit entries.
func (r *Repo) ListAuditLogs(ctx context.Context, source string, page, pageSize int) ([]AuditLog, int64, error) {
	q := r.db.WithContext(ctx).Model(&AuditLog{})
	if source != "" {
		q = q.Where("source = ?", source)
	}
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	q = applyPagination(q, page, pageSize)
	var list []AuditLog
	if err := q.Order("id DESC").Find(&list).Error; err != nil {
		return nil, 0, err
	}
	for i := range list {
		normalizeAuditLog(&list[i])
	}
	return list, total, nil
}

// GetSystemSetting fetches a persisted runtime setting by key.
func (r *Repo) GetSystemSetting(ctx context.Context, key string) (*SystemSetting, error) {
	var s SystemSetting
	if err := r.db.WithContext(ctx).Where("setting_key = ?", key).First(&s).Error; err != nil {
		return nil, err
	}
	s.UpdatedAt = tz.InUTC8(s.UpdatedAt)
	return &s, nil
}

// SaveSystemSetting upserts a persisted runtime setting.
func (r *Repo) SaveSystemSetting(ctx context.Context, setting *SystemSetting) error {
	if setting == nil || strings.TrimSpace(setting.Key) == "" {
		return fmt.Errorf("system setting key is required")
	}
	setting.UpdatedAt = tz.Now()
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "setting_key"}},
		DoUpdates: clause.AssignmentColumns([]string{"value_json", "updated_by", "updated_at"}),
	}).Create(setting).Error
}

// DeleteSystemSetting deletes a persisted runtime setting override (no error if absent).
func (r *Repo) DeleteSystemSetting(ctx context.Context, key string) error {
	return r.db.WithContext(ctx).Where("setting_key = ?", key).Delete(&SystemSetting{}).Error
}

// IsNotFound reports whether an error is a record-not-found error.
func IsNotFound(err error) bool {
	return errors.Is(err, gorm.ErrRecordNotFound)
}

func applyPagination(q *gorm.DB, page, pageSize int) *gorm.DB {
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}
	if page <= 0 {
		page = 1
	}
	return q.Limit(pageSize).Offset((page - 1) * pageSize)
}

func normalizeNode(n *Node) {
	if n == nil {
		return
	}
	if n.MetricsAlertEnabled == nil {
		n.MetricsAlertEnabled = BoolPtr(true)
	}
	n.LastSeenAt = tz.InUTC8(n.LastSeenAt)
	n.CreatedAt = tz.InUTC8(n.CreatedAt)
	n.UpdatedAt = tz.InUTC8(n.UpdatedAt)
}

func normalizeNodeMetric(m *NodeMetric) {
	if m == nil {
		return
	}
	m.CreatedAt = tz.InUTC8(m.CreatedAt)
}

func normalizeService(s *Service) {
	if s == nil {
		return
	}
	if s.Enabled == nil {
		s.Enabled = BoolPtr(true)
	}
	s.CreatedAt = tz.InUTC8(s.CreatedAt)
	s.UpdatedAt = tz.InUTC8(s.UpdatedAt)
}

func normalizeHealEvent(ev *HealEvent) {
	if ev == nil {
		return
	}
	ev.DownAt = tz.InUTC8(ev.DownAt)
	ev.RecoveredAt = tz.PtrInUTC8(ev.RecoveredAt)
	ev.CreatedAt = tz.InUTC8(ev.CreatedAt)
}

func normalizeTaskExecution(t *TaskExecution) {
	if t == nil {
		return
	}
	t.StartedAt = tz.PtrInUTC8(t.StartedAt)
	t.FinishedAt = tz.PtrInUTC8(t.FinishedAt)
	t.CreatedAt = tz.InUTC8(t.CreatedAt)
}

func normalizeAuditLog(entry *AuditLog) {
	if entry == nil {
		return
	}
	entry.CreatedAt = tz.InUTC8(entry.CreatedAt)
}
