package monitor

import (
	"context"
	"sync"
	"time"

	"Proxy2API/internal/config"
	"Proxy2API/internal/state"
)

// ProjectSummary is the control-plane view of one isolated runtime.
type ProjectSummary struct {
	ID                 string    `json:"id"`
	Name               string    `json:"name"`
	Enabled            bool      `json:"enabled"`
	Autostart          bool      `json:"autostart"`
	Status             string    `json:"status"`
	LastError          string    `json:"last_error,omitempty"`
	StartedAt          time.Time `json:"started_at,omitempty"`
	ConfigPath         string    `json:"config_path"`
	Mode               string    `json:"mode,omitempty"`
	ListenerAddress    string    `json:"listener_address,omitempty"`
	ListenerPort       uint16    `json:"listener_port,omitempty"`
	MultiPortAddress   string    `json:"multi_port_address,omitempty"`
	MultiPortBase      uint16    `json:"multi_port_base,omitempty"`
	ClashAPIPort       uint16    `json:"clash_api_port,omitempty"`
	NodeCount          int       `json:"node_count"`
	MonitoredNodeCount int       `json:"monitored_node_count"`
	HealthyNodeCount   int       `json:"healthy_node_count"`
	HealthRate         float64   `json:"health_rate"`
	SubscriptionCount  int       `json:"subscription_count"`
	// Cooldown mirrors the project's idle cool-down: while active the automatic
	// health-check sweep is paused because no application has used the nodes.
	Cooldown CooldownSummary        `json:"cooldown"`
	Settings ProjectRuntimeSettings `json:"settings"`
}

// CooldownSummary is the control-plane view of one project's cool-down state.
type CooldownSummary struct {
	// Active is true while automatic probing is paused.
	Active bool `json:"active"`
	// Manual distinguishes an operator-triggered cool-down from an idle one.
	Manual bool `json:"manual"`
	// Since is when the current cool-down started (zero while inactive).
	Since time.Time `json:"since,omitempty"`
	// LastApplied is when an application last used the project's nodes.
	LastApplied time.Time `json:"last_applied_at,omitempty"`
	// IdleFor is how long the project has gone without a node application.
	IdleFor string `json:"idle_for,omitempty"`
	// Duration is the configured idle threshold, as a duration string.
	Duration string `json:"duration,omitempty"`
	// Enabled reports whether the idle cool-down feature is switched on.
	Enabled bool `json:"enabled"`
}

type ProjectRuntimeSettings struct {
	Mode                          string                      `json:"mode"`
	ExternalIP                    string                      `json:"external_ip"`
	SkipCertVerify                bool                        `json:"skip_cert_verify"`
	Listener                      ProjectListenerSettings     `json:"listener"`
	MultiPort                     ProjectMultiPortSettings    `json:"multi_port"`
	Pool                          ProjectPoolSettings         `json:"pool"`
	Sticky                        ProjectStickySettings       `json:"sticky"`
	Probe                         ProjectProbeSettings        `json:"probe"`
	Cooldown                      ProjectCooldownSettings     `json:"cooldown"`
	SubscriptionRefresh           ProjectSubscriptionSettings `json:"subscription_refresh"`
	SelectedSubscriptions         []string                    `json:"selected_subscriptions,omitempty"`
	ExcludedSubscriptions         []string                    `json:"excluded_subscriptions,omitempty"`
	SubscriptionPriorityOverrides map[string]int              `json:"subscription_priority_overrides"`
	NodePriorityOverrides         map[string]int              `json:"node_priority_overrides"`
	ExcludedNodes                 []string                    `json:"excluded_nodes,omitempty"`
}

type ProjectListenerSettings struct {
	Address  string `json:"address"`
	Port     uint16 `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type ProjectMultiPortSettings struct {
	Address      string `json:"address"`
	BasePort     uint16 `json:"base_port"`
	ReserveCount uint16 `json:"reserve_count"`
	UsedCount    int    `json:"used_count"`
	Username     string `json:"username"`
	Password     string `json:"password"`
}

type ProjectPoolSettings struct {
	Mode              string `json:"mode"`
	FailureThreshold  int    `json:"failure_threshold"`
	BlacklistDuration string `json:"blacklist_duration"`
	RetryEnabled      bool   `json:"retry_enabled"`
	RetryAttempts     int    `json:"retry_attempts"`
}

type ProjectStickySettings struct {
	Enabled bool   `json:"enabled"`
	Port    uint16 `json:"port"`
}

type ProjectProbeSettings struct {
	Target      string `json:"target"`
	Interval    string `json:"interval"`
	Timeout     string `json:"timeout"`
	Concurrency int    `json:"concurrency"`
	// GlobalOverride reports that the workspace-wide latency target currently
	// overrides this project's probe.target, so the panel can disable the input
	// instead of letting an edit be silently replaced on the next load.
	GlobalOverride bool `json:"global_override,omitempty"`
}

type ProjectSubscriptionSettings struct {
	Enabled  bool   `json:"enabled"`
	Interval string `json:"interval"`
}

// ProjectCooldownSettings is the editable idle cool-down policy of a project.
// Duration is a Go duration string ("1h"); the project enters cool-down once it
// has gone that long without any node application.
type ProjectCooldownSettings struct {
	Enabled  bool   `json:"enabled"`
	Duration string `json:"duration"`
}

type ProjectPortRange struct {
	Start uint16 `json:"start"`
	End   uint16 `json:"end"`
}

type ProjectPortUsage struct {
	ProjectID   string             `json:"project_id"`
	ProjectName string             `json:"project_name"`
	Ranges      []ProjectPortRange `json:"ranges"`
}

type ProjectPortRecommendations struct {
	ListenerPort  uint16 `json:"listener_port"`
	MultiPortBase uint16 `json:"multi_port_base"`
	StickyPort    uint16 `json:"sticky_port"`
}

type ProjectPortHints struct {
	Occupied    []ProjectPortUsage         `json:"occupied"`
	Recommended ProjectPortRecommendations `json:"recommended"`
}

type ProjectCreateRequest struct {
	ID            string                  `json:"id"`
	Name          string                  `json:"name"`
	Mode          string                  `json:"mode"`
	ListenerPort  uint16                  `json:"listener_port"`
	MultiPortBase uint16                  `json:"multi_port_base"`
	Enabled       *bool                   `json:"enabled,omitempty"`
	Autostart     *bool                   `json:"autostart,omitempty"`
	Settings      *ProjectRuntimeSettings `json:"settings,omitempty"`
}

type ProjectUpdateRequest struct {
	Name      *string                 `json:"name,omitempty"`
	Enabled   *bool                   `json:"enabled,omitempty"`
	Autostart *bool                   `json:"autostart,omitempty"`
	Settings  *ProjectRuntimeSettings `json:"settings,omitempty"`
}

type ProjectDeleteResult struct {
	ProjectID    string `json:"project_id"`
	DataDeleted  bool   `json:"data_deleted"`
	DataRetained bool   `json:"data_retained"`
	Warning      string `json:"warning,omitempty"`
}

type ProjectHealthSummary struct {
	ID             string  `json:"id"`
	Name           string  `json:"name"`
	Status         string  `json:"status"`
	NodeCount      int     `json:"node_count"`
	HealthyNodes   int     `json:"healthy_nodes"`
	MonitoredNodes int     `json:"monitored_nodes"`
	HealthRate     float64 `json:"health_rate"`
}

type TrafficHistory interface {
	LoadTrafficMonth(month string) (state.TrafficMonth, error)
	LoadTrafficUsage() (state.UsageTotals, error)
}

type SystemSettings struct {
	Management config.ControlManagementConfig `json:"management"`
	// Proxy is the workspace-wide upstream proxy used by the subscription
	// fallback once a direct update and the project's own proxy have failed.
	Proxy config.SystemProxyConfig `json:"proxy"`
	// LatencyTest is the workspace-wide latency / health-check destination. While
	// enabled it overrides every project's probe.target.
	LatencyTest config.LatencyTestConfig `json:"latency_test"`
	Log         config.LogConfig         `json:"log"`
	// UI carries WebUI display preferences. The interval is a duration string
	// ("10s") so the browser never has to know Go's nanosecond encoding.
	UI UISettings `json:"ui"`
}

// UISettings is the API shape of the workspace UI preferences.
type UISettings struct {
	// RefreshInterval is the dashboard auto-refresh period. An empty value
	// leaves the stored setting untouched.
	RefreshInterval string `json:"refresh_interval"`
}

// ProjectBinding contains the per-project dependencies used by the existing
// monitoring handlers. A binding is resolved for every request so reloads can
// replace a project's live config without leaving stale pointers in the server.
type ProjectBinding struct {
	ID                    string
	Name                  string
	CatalogOnly           bool
	Config                *config.Config
	SharedConfig          *config.Config
	SharedConfigMu        *sync.RWMutex
	Monitor               *Manager
	NodeManager           NodeManager
	SubscriptionRefresher SubscriptionRefresher
	TrafficHistory        TrafficHistory
	LogBuffer             *LogBuffer
}

// ProjectController is implemented by the project registry and consumed by
// the process-wide management server.
type ProjectController interface {
	DefaultProjectID() string
	ListProjects() []ProjectSummary
	ProjectHealthSummaries() []ProjectHealthSummary
	ProjectPortHints() ProjectPortHints
	Project(id string) (ProjectBinding, error)
	SharedCatalog() (ProjectBinding, error)
	CreateProject(ctx context.Context, request ProjectCreateRequest) (ProjectSummary, error)
	UpdateProject(ctx context.Context, id string, request ProjectUpdateRequest) (ProjectSummary, error)
	DeleteProjectWithData(ctx context.Context, id string, deleteData bool) (ProjectDeleteResult, error)
	StartProject(ctx context.Context, id string) error
	StopProject(ctx context.Context, id string) error
	// CooldownProject parks a project in cool-down by hand: automatic probing
	// stops until it is released or a new application uses the project.
	CooldownProject(ctx context.Context, id string) error
	// ReleaseProject clears a manual cool-down and resumes automatic probing.
	ReleaseProject(ctx context.Context, id string) error
	ReloadProject(ctx context.Context, id string) error
	ReloadProjectSources(ctx context.Context, id string) error
	ReloadSharedSources(ctx context.Context) error
	RewriteSharedSubscriptionReferences(oldURL, newURL string) error
	ApplySharedSubscriptionMembership(rawURL string, include, exclude []string) error
	ApplySharedSubscriptionPriority(rawURL string, priority int, projectIDs []string) error
	// ApplySharedNodeMembership controls which projects inherit a shared node by
	// maintaining each project's excluded_nodes list. Projects absent from both
	// lists keep their current relationship.
	ApplySharedNodeMembership(nodeID string, include, exclude []string) error
	// ApplySharedNodeMembershipMany applies one scope decision to several shared
	// nodes at once, used by batch import.
	ApplySharedNodeMembershipMany(nodeIDs []string, include, exclude []string) error
	ApplySharedNodePriorities(nodeIDs []string, priority int, inherit bool, projectIDs []string) error
	// PruneSharedNodeMemberships drops stale node IDs from every project's
	// excluded_nodes list after a node is deleted or its identity changes.
	PruneSharedNodeMemberships(nodeIDs []string) error
	RewriteSharedNodePriorityReferences(oldID, newID string) error
	PruneSharedNodePriorityOverrides(nodeIDs []string) error
	// NodeProjectIDs reports which projects currently inherit a shared node.
	NodeProjectIDs(nodeID string) ([]string, error)
	SystemSettings() SystemSettings
	UpdateSystemSettings(ctx context.Context, settings SystemSettings) error
	ClearTrafficHistory(ctx context.Context) error
	// ExportBackup collects one project (all=false) or the whole workspace
	// (all=true) into a portable backup document.
	ExportBackup(ctx context.Context, projectID string, all bool) (BackupBundle, error)
	// ImportBackup restores a backup document. Shared sources are merged
	// additively; project data is replaced unless mode is "skip".
	ImportBackup(ctx context.Context, bundle BackupBundle, mode string) (BackupImportResult, error)
}
