package monitor

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	mathrand "math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"Proxy2API/internal/config"
	"Proxy2API/internal/state"
	"golang.org/x/sync/semaphore"
)

//go:embed assets
var embeddedFS embed.FS

// assetsFS is the embedded WebUI asset directory (index.html, echarts, …).
// Serving the charting library from the binary keeps the dashboard working on
// hosts that cannot reach a public CDN.
var assetsFS = func() fs.FS {
	sub, err := fs.Sub(embeddedFS, "assets")
	if err != nil {
		panic("monitor: 无法打开内嵌资源目录: " + err.Error())
	}
	return sub
}()

// The HTML and its editor share a JavaScript API. A new editor must have a new
// cache key even when the client's previous copy is still fresh.
var indexHTML = func() []byte {
	page, err := fs.ReadFile(assetsFS, "index.html")
	if err != nil {
		panic(err)
	}
	editor, err := fs.ReadFile(assetsFS, "upstream.js")
	if err != nil {
		panic(err)
	}
	digest := sha256.Sum256(editor)
	return bytes.Replace(page, []byte("{{upstreamJSVersion}}"), []byte(hex.EncodeToString(digest[:])), 1)
}()

// serveEmbeddedAsset serves one file from assetsFS. The assets ship inside the
// binary, so a long cache lifetime is safe as long as the URL carries a version
// query (index.html appends ?v=...); bumping it invalidates the browser cache.
func serveEmbeddedAsset(w http.ResponseWriter, r *http.Request, name string) {
	data, err := fs.ReadFile(assetsFS, name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", assetContentType(name))
	w.Header().Set("Cache-Control", "public, max-age=86400")
	_, _ = w.Write(data)
}

// assetContentType maps the embedded asset extension to its media type. The set
// is deliberately small: everything here ships with the binary.
func assetContentType(name string) string {
	switch {
	case strings.HasSuffix(name, ".js"):
		return "application/javascript; charset=utf-8"
	case strings.HasSuffix(name, ".json"), strings.HasSuffix(name, ".geojson"):
		return "application/json; charset=utf-8"
	case strings.HasSuffix(name, ".css"):
		return "text/css; charset=utf-8"
	case strings.HasSuffix(name, ".svg"):
		return "image/svg+xml"
	default:
		return "application/octet-stream"
	}
}

// Session represents a user session with expiration.
type Session struct {
	Token     string
	CreatedAt time.Time
	ExpiresAt time.Time
}

type probeCancelState struct {
	mu     sync.Mutex
	cancel context.CancelFunc
}

func (state *probeCancelState) set(cancel context.CancelFunc) {
	state.mu.Lock()
	state.cancel = cancel
	state.mu.Unlock()
}

func (state *probeCancelState) clear() {
	state.mu.Lock()
	state.cancel = nil
	state.mu.Unlock()
}

func (state *probeCancelState) cancelCurrent() bool {
	state.mu.Lock()
	cancel := state.cancel
	state.mu.Unlock()
	if cancel == nil {
		return false
	}
	cancel()
	return true
}

// NodeManager exposes config node CRUD and reload operations.
type NodeManager interface {
	ListConfigNodes(ctx context.Context) ([]config.NodeConfig, error)
	CreateNode(ctx context.Context, node config.NodeConfig) (config.NodeConfig, error)
	ImportConfigNodes(ctx context.Context, nodes []config.NodeConfig) ([]config.NodeConfig, int, error)
	UpdateNode(ctx context.Context, name string, node config.NodeConfig) (config.NodeConfig, error)
	DeleteNode(ctx context.Context, name string) error
	DeleteNodes(ctx context.Context, names []string) (int, error)
	TriggerReload(ctx context.Context) error
}

// Sentinel errors for node operations.
var (
	ErrNodeNotFound = errors.New("节点不存在")
	ErrNodeConflict = errors.New("节点名称或端口已存在")
	ErrInvalidNode  = errors.New("无效的节点配置")
)

// SubscriptionRefresher interface for subscription manager.
type SubscriptionRefresher interface {
	RefreshNow() error
	RefreshSelected(urls []string) (SubscriptionRefreshResult, error)
	UpdateSchedules(map[string]config.SubscriptionUpdateConfig)
	Status() SubscriptionStatus
	Subscriptions() []SubscriptionInfo
	UpdateConfig(urls []string, enabled bool, interval time.Duration)
	UpdateConfigAndRefresh(urls []string, enabled bool, interval time.Duration, refreshURLs []string) (SubscriptionRefreshResult, error)
	SetSubscriptionEnabled(rawURL string, enabled bool) error
	// EnableBlockReason returns a non-empty reason when the subscription must
	// not be enabled (expired or out of traffic). An empty string means the
	// subscription is unconstrained and may be toggled freely.
	EnableBlockReason(rawURL string) string
}

// SubscriptionRefreshResult belongs to one request, even if another update
// finishes before the HTTP handler has built the current subscription list.
type SubscriptionRefreshResult struct {
	FailedURLs []string
	SyncError  string
	NodeCount  int // Nodes from successfully refreshed URLs in this request.
}

// SubscriptionStatus represents subscription refresh status.
type SubscriptionStatus struct {
	LastRefresh   time.Time `json:"last_refresh"`
	NextRefresh   time.Time `json:"next_refresh"`
	NodeCount     int       `json:"node_count"`
	LastError     string    `json:"last_error,omitempty"`
	LastSyncError string    `json:"sync_error,omitempty"`
	RefreshCount  int       `json:"refresh_count"`
	IsRefreshing  bool      `json:"is_refreshing"`
	NodesModified bool      `json:"nodes_modified"` // True if nodes.txt was modified since last refresh
	// Result of the most recent refresh pass, split by how each subscription
	// was obtained. The counters stay from the previous pass when a refresh
	// contacts no subscription at all.
	LastFetchDirect int `json:"last_fetch_direct"`
	LastFetchProxy  int `json:"last_fetch_proxy"`
	LastFetchFailed int `json:"last_fetch_failed"`
}

// Subscription lifecycle statuses set by the traffic/expiry rule.
const (
	SubscriptionStatusExpired        = "expired"
	SubscriptionStatusQuotaExhausted = "quota_exhausted"
)

// User-facing reasons that accompany the lifecycle statuses above.
const (
	SubscriptionReasonExpired        = "过期"
	SubscriptionReasonQuotaExhausted = "流量用尽"
)

// SubscriptionStatusCloseReason maps a lifecycle status to its user-facing
// reason, returning an empty string for statuses that are not a rule-driven
// close.
func SubscriptionStatusCloseReason(status string) string {
	switch status {
	case SubscriptionStatusExpired:
		return SubscriptionReasonExpired
	case SubscriptionStatusQuotaExhausted:
		return SubscriptionReasonQuotaExhausted
	}
	return ""
}

// SubscriptionInactiveReason reports why a subscription must not be enabled
// right now, based on the traffic and expiry metadata reported by its provider.
// An empty string means the subscription is unconstrained — no quota and no
// expiry date — and may be toggled freely. This is the single source of truth
// for the enable gate; the panel mirrors it through SubscriptionInfo.BlockReason.
func SubscriptionInactiveReason(info SubscriptionInfo) string {
	if info.ExpiresAt > 0 && info.ExpiresAt <= time.Now().Unix() {
		return SubscriptionReasonExpired
	}
	if info.TotalBytes > 0 && info.UsedBytes >= info.TotalBytes {
		return SubscriptionReasonQuotaExhausted
	}
	return ""
}

// SubscriptionInfo describes the latest state reported by one subscription.
type SubscriptionInfo struct {
	AutoUpdate      bool      `json:"auto_update"`
	RefreshInterval string    `json:"refresh_interval"`
	Priority        int       `json:"priority"`
	NextRefresh     time.Time `json:"next_refresh"`
	UpstreamSummary string    `json:"upstream_summary,omitempty"`
	ID              string    `json:"id"`
	URL             string    `json:"url"`
	Name            string    `json:"name"`
	Status          string    `json:"status"`
	UsedByProjects  []string  `json:"used_by_projects"`
	NodeCount       int       `json:"node_count"`
	ValidNodeCount  int       `json:"valid_node_count,omitempty"`
	ProbedNodeCount int       `json:"probed_node_count,omitempty"`
	Included        bool      `json:"included"`
	Enabled         bool      `json:"enabled"`
	UploadBytes     int64     `json:"upload_bytes"`
	DownloadBytes   int64     `json:"download_bytes"`
	UsedBytes       int64     `json:"used_bytes"`
	TotalBytes      int64     `json:"total_bytes"`
	RemainingBytes  int64     `json:"remaining_bytes"`
	// Usage is local proxy traffic in the current project/global scope. The
	// provider's upload/download/used/total fields above remain quota metadata.
	Usage     *state.TrafficUsage `json:"usage"`
	ExpiresAt int64               `json:"expires_at"`
	// BlockReason is non-empty while the traffic/expiry rule forbids enabling
	// this subscription, even if the visible status was replaced by a transient
	// refresh error. The panel uses it to keep the enable toggle disabled.
	BlockReason string `json:"block_reason,omitempty"`
	// GlobalDisabled reports that the shared catalog closed this subscription.
	// Every project inherits the close and cannot override it, so the project
	// view uses this to explain why the subscription cannot be enabled locally.
	GlobalDisabled bool      `json:"global_disabled,omitempty"`
	LastRefresh    time.Time `json:"last_refresh"`
	LastError      string    `json:"last_error,omitempty"`
	// LastSuccess dates the cached provider metadata and nodes across failed attempts.
	LastSuccess time.Time `json:"-"`
	// FetchChannel records how the latest successful update was obtained:
	// "direct", "project_proxy" or "system_proxy".
	FetchChannel string `json:"fetch_channel,omitempty"`
}

// Server exposes HTTP endpoints for monitoring.
type Server struct {
	cfg         Config
	cfgMu       *sync.RWMutex  // 保护动态配置字段；项目视图共享所属项目的锁
	cfgSrc      *config.Config // 可持久化的配置对象
	sharedCfg   *config.Config
	sharedCfgMu *sync.RWMutex
	mgr         *Manager
	srv         *http.Server
	logger      *log.Logger
	projects    ProjectController
	projectID   string
	catalogOnly bool
	logBuffer   *LogBuffer
	systemUsage *systemUsageSampler

	// Session management
	sessionMu  sync.RWMutex
	sessions   map[string]*Session
	sessionTTL time.Duration

	// probeAllInFlight bounds batch "probe all" to a single concurrent run.
	// Without it, N simultaneous requests each spin up to `concurrency` probes,
	// multiplying total in-flight dials and starving host fd/memory limits.
	probeAllInFlight *atomic.Bool
	probeCancel      *probeCancelState
	projectProbeMu   sync.Mutex
	projectProbeGate map[string]*atomic.Bool
	projectProbeStop map[string]*probeCancelState
	projectConfigMu  sync.Mutex
	projectConfigMap map[string]*sync.RWMutex
	routingMu        *sync.Mutex // shared by synchronous and queued routing edits across scopes

	subRefresher   SubscriptionRefresher
	nodeMgr        NodeManager
	trafficHistory TrafficHistory

	// tasks owns long-running mutations and probes. It is shared by every
	// project-scoped view of this server so a task can outlive the submitting
	// HTTP request and still be queried through /api/tasks.
	tasks *TaskManager
}

// NewServer constructs a server; it can be nil when disabled.
func NewServer(cfg Config, mgr *Manager, logger *log.Logger) *Server {
	if !cfg.Enabled {
		return nil
	}
	if logger == nil {
		logger = log.Default()
	}

	systemSampler := &systemUsageSampler{}
	_, _ = systemSampler.sample()
	s := &Server{
		cfg:              cfg,
		cfgMu:            &sync.RWMutex{},
		mgr:              mgr,
		logger:           logger,
		logBuffer:        SharedLogBuffer,
		sessions:         make(map[string]*Session),
		sessionTTL:       24 * time.Hour,
		probeAllInFlight: &atomic.Bool{},
		probeCancel:      &probeCancelState{},
		projectProbeGate: make(map[string]*atomic.Bool),
		projectProbeStop: make(map[string]*probeCancelState),
		projectConfigMap: make(map[string]*sync.RWMutex),
		routingMu:        &sync.Mutex{},
		systemUsage:      systemSampler,
		tasks:            NewTaskManager(0),
	}
	if cfg.StateStore != nil {
		s.trafficHistory = cfg.StateStore
	}

	// Start session cleanup goroutine
	go s.cleanupExpiredSessions()

	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleIndex)
	// Static assets are served before the SPA catch-all; net/http picks the
	// longest matching pattern, so /assets/... never reaches handleIndex.
	mux.HandleFunc("/assets/", s.handleAsset)
	mux.HandleFunc("/api/auth", s.handleAuth)
	mux.HandleFunc("/api/tasks", s.withAuth(s.handleTasks))
	mux.HandleFunc("/api/tasks/", s.withAuth(s.handleTaskRoute))
	mux.HandleFunc("/api/projects", s.withAuth(s.handleProjects))
	mux.HandleFunc("/api/projects/", s.withAuth(s.handleProjectRoute))
	mux.HandleFunc("/api/dashboard/global", s.withAuth(s.handleGlobalDashboard))
	mux.HandleFunc("/api/system/settings", s.withAuth(s.handleSystemSettings))
	mux.HandleFunc("/api/system/traffic/history", s.withAuth(s.handleClearTrafficHistory))
	mux.HandleFunc("/api/system/proxy/test", s.withAuth(s.handleSystemProxyTest))
	mux.HandleFunc("/api/system/ports", s.withAuth(s.handleSystemPorts))
	mux.HandleFunc("/api/settings", s.withAuth(s.withDefaultProject((*Server).handleSettings)))
	mux.HandleFunc("/api/nodes", s.withAuth(s.withDefaultProject((*Server).handleNodes)))
	mux.HandleFunc("/api/nodes/online", s.withAuth(s.withDefaultProject((*Server).handleOnlineNodes)))
	mux.HandleFunc("/api/nodes/by-port", s.withAuth(s.withDefaultProject((*Server).handleNodeByPort)))
	mux.HandleFunc("/api/upstreams", s.withAuth(s.withDefaultProject((*Server).handleUpstreams)))
	mux.HandleFunc("/api/upstreams/candidates", s.withAuth(s.withDefaultProject((*Server).handleUpstreamCandidates)))
	mux.HandleFunc("/api/upstreams/test", s.withAuth(s.withDefaultProject((*Server).handleUpstreamTest)))
	mux.HandleFunc("/api/nodes/config", s.withAuth(s.withDefaultProject((*Server).handleConfigNodes)))
	mux.HandleFunc("/api/nodes/config/", s.withAuth(s.withDefaultProject((*Server).handleConfigNodeItem)))
	mux.HandleFunc("/api/nodes/import", s.withAuth(s.withDefaultProject((*Server).handleNodeImport)))
	mux.HandleFunc("/api/nodes/probe-all", s.withAuth(s.withDefaultProject((*Server).handleProbeAll)))
	mux.HandleFunc("/api/nodes/probe-cancel", s.withAuth(s.withDefaultProject((*Server).handleProbeCancel)))
	mux.HandleFunc("/api/nodes/batch", s.withAuth(s.withDefaultProject((*Server).handleNodeBatch)))
	mux.HandleFunc("/api/nodes/", s.withAuth(s.withDefaultProject((*Server).handleNodeAction)))
	mux.HandleFunc("/api/debug", s.withAuth(s.withDefaultProject((*Server).handleDebug)))
	mux.HandleFunc("/api/export", s.withAuth(s.withDefaultProject((*Server).handleExport)))
	// Backup export/import is workspace-scoped on purpose: a single project
	// backup still has to reach the shared catalog, so it cannot ride the
	// per-project runtime mux.
	mux.HandleFunc("/api/backup", s.withAuth(s.handleBackup))
	mux.HandleFunc("/api/backup/import", s.withAuth(s.handleBackupImport))
	mux.HandleFunc("/api/subscription/status", s.withAuth(s.withDefaultProject((*Server).handleSubscriptionStatus)))
	mux.HandleFunc("/api/subscription/refresh", s.withAuth(s.withDefaultProject((*Server).handleSubscriptionRefresh)))
	mux.HandleFunc("/api/subscription/config", s.withAuth(s.withDefaultProject((*Server).handleSubscriptionConfig)))
	mux.HandleFunc("/api/subscriptions", s.withAuth(s.withDefaultProject((*Server).handleSubscriptions)))
	mux.HandleFunc("/api/subscriptions/settings", s.withAuth(s.withDefaultProject((*Server).handleSubscriptionSettings)))
	mux.HandleFunc("/api/subscriptions/refresh", s.withAuth(s.withDefaultProject((*Server).handleManagedSubscriptionRefresh)))
	mux.HandleFunc("/api/sticky/fixed-node", s.withAuth(s.withDefaultProject((*Server).handleStickyNode)))
	// Keep the old endpoint as a compatibility alias; its behavior now targets
	// the sticky listener instead of the primary pool listener.
	mux.HandleFunc("/api/pool/fixed-node", s.withAuth(s.withDefaultProject((*Server).handleStickyNode)))
	mux.HandleFunc("/api/reload", s.withAuth(s.withDefaultProject((*Server).handleReload)))
	mux.HandleFunc("/api/traffic/calendar", s.withAuth(s.withDefaultProject((*Server).handleTrafficCalendar)))
	mux.HandleFunc("/api/traffic", s.withAuth(s.withDefaultProject((*Server).handleTraffic)))
	mux.HandleFunc("/api/logs", s.withAuth(s.withDefaultProject((*Server).handleLogs)))
	s.srv = &http.Server{Addr: cfg.Listen, Handler: mux}
	return s
}

type scopedProjectHandler func(*Server, http.ResponseWriter, *http.Request)

// SetProjectController switches the server to multi-project routing. Existing
// top-level API paths continue to resolve through the configured default
// project.
func (s *Server) SetProjectController(controller ProjectController) {
	if s != nil {
		s.projects = controller
	}
}

func (s *Server) withDefaultProject(next scopedProjectHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.projects == nil {
			next(s, w, r)
			return
		}
		projectID := strings.TrimSpace(s.projects.DefaultProjectID())
		globalScope := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("scope")), "global")
		if globalScope || projectID == "" {
			binding, err := s.projects.SharedCatalog()
			if err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				writeJSON(w, map[string]any{"error": err.Error()})
				return
			}
			next(s.scopedProject(binding), w, r)
			return
		}
		binding, err := s.projects.Project(projectID)
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		next(s.scopedProject(binding), w, r)
	}
}

func (s *Server) scopedProject(binding ProjectBinding) *Server {
	cfg := s.cfg
	cfg.StateStore = nil
	cfg.ProbeTarget = binding.Config.ProbeTargetOrDefault()
	cfg.ProbeInterval = binding.Config.ProbeIntervalOrDefault()
	cfg.ProbeTimeout = binding.Config.ProbeTimeoutOrDefault()
	cfg.ProbeConcurrency = binding.Config.ProbeConcurrencyOrDefault()
	cfg.ExternalIP = binding.Config.ExternalIP
	cfg.SkipCertVerify = binding.Config.SkipCertVerify
	cfg.StickyNode = binding.Config.Sticky.FixedNode
	cfg.TrafficAPI = fmt.Sprintf("http://127.0.0.1:%d/traffic", binding.Config.ClashAPIPort)
	if binding.Config.Mode == "multi-port" || binding.Config.Mode == "hybrid" {
		cfg.ProxyUsername = binding.Config.MultiPort.Username
		cfg.ProxyPassword = binding.Config.MultiPort.Password
	} else {
		cfg.ProxyUsername = binding.Config.Listener.Username
		cfg.ProxyPassword = binding.Config.Listener.Password
	}
	logBuffer := binding.LogBuffer
	if logBuffer == nil {
		logBuffer = SharedLogBuffer
	}
	return &Server{
		cfg:              cfg,
		cfgMu:            s.configLock(binding.ID),
		cfgSrc:           binding.Config,
		sharedCfg:        binding.SharedConfig,
		sharedCfgMu:      binding.SharedConfigMu,
		mgr:              binding.Monitor,
		logger:           s.logger,
		projects:         s.projects,
		projectID:        binding.ID,
		catalogOnly:      binding.CatalogOnly,
		logBuffer:        logBuffer,
		probeAllInFlight: s.probeGate(binding.ID),
		probeCancel:      s.probeStop(binding.ID),
		subRefresher:     binding.SubscriptionRefresher,
		nodeMgr:          binding.NodeManager,
		trafficHistory:   binding.TrafficHistory,
		// Per-view maps and shared runtime bookkeeping are inherited from the
		// calling server so a scoped view is never left with a nil map. Without
		// this, re-scoping a view (or calling configLock/probeGate on it) panics
		// with "assignment to entry in nil map".
		projectConfigMap: s.projectConfigMap,
		routingMu:        s.routingMu,
		projectProbeGate: s.projectProbeGate,
		projectProbeStop: s.projectProbeStop,
		sessions:         s.sessions,
		sessionTTL:       s.sessionTTL,
		systemUsage:      s.systemUsage,
		tasks:            s.tasks,
	}
}

func (s *Server) ensureSharedSourceOwner(w http.ResponseWriter) bool {
	if s.projects == nil || s.sharedCfg != nil {
		return true
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	writeJSON(w, map[string]any{"error": "共享节点和订阅配置未初始化"})
	return false
}

func (s *Server) sharedSourceConfig() *config.Config {
	if s.sharedCfg != nil {
		return s.sharedCfg
	}
	return s.cfgSrc
}

func (s *Server) sharedSourceLock() *sync.RWMutex {
	if s.sharedCfgMu != nil {
		return s.sharedCfgMu
	}
	return s.cfgMu
}

func (s *Server) hasProjectScope() bool {
	return s.projects != nil && !s.catalogOnly && strings.TrimSpace(s.projectID) != ""
}

func appendUniqueString(values []string, value string) []string {
	value = strings.TrimSpace(value)
	if value == "" {
		return values
	}
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

func removeStringValue(values []string, value string) []string {
	filtered := make([]string, 0, len(values))
	for _, existing := range values {
		if existing != value {
			filtered = append(filtered, existing)
		}
	}
	return filtered
}

// setCurrentProjectSubscriptionIncluded persists only the current project's
// relationship to a shared subscription. The shared catalog itself is not
// changed here.
func (s *Server) setCurrentProjectSubscriptionIncluded(rawURL string, included bool, catalogURLs []string) error {
	if !s.hasProjectScope() || s.cfgSrc == nil {
		return nil
	}
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	previousSelected := append([]string(nil), s.cfgSrc.SelectedSubscriptions...)
	previousExcluded := append([]string(nil), s.cfgSrc.ExcludedSubscriptions...)
	if included {
		if len(s.cfgSrc.SelectedSubscriptions) > 0 {
			s.cfgSrc.SelectedSubscriptions = appendUniqueString(s.cfgSrc.SelectedSubscriptions, rawURL)
		}
		s.cfgSrc.ExcludedSubscriptions = removeStringValue(s.cfgSrc.ExcludedSubscriptions, rawURL)
	} else {
		hadExplicitSelection := len(s.cfgSrc.SelectedSubscriptions) > 0
		s.cfgSrc.SelectedSubscriptions = removeStringValue(s.cfgSrc.SelectedSubscriptions, rawURL)
		s.cfgSrc.ExcludedSubscriptions = appendUniqueString(s.cfgSrc.ExcludedSubscriptions, rawURL)
		// An empty selected_subscriptions list historically means "all". When
		// the last explicit selection is removed, exclude the whole catalog so
		// the project correctly remains empty instead of suddenly selecting all.
		if hadExplicitSelection && len(s.cfgSrc.SelectedSubscriptions) == 0 {
			for _, configuredURL := range catalogURLs {
				s.cfgSrc.ExcludedSubscriptions = appendUniqueString(s.cfgSrc.ExcludedSubscriptions, configuredURL)
			}
		}
	}
	if err := s.cfgSrc.SaveSettings(); err != nil {
		s.cfgSrc.SelectedSubscriptions = previousSelected
		s.cfgSrc.ExcludedSubscriptions = previousExcluded
		return fmt.Errorf("保存项目订阅关联: %w", err)
	}
	return nil
}

// subscriptionGloballyDisabled reports whether the shared catalog closed this
// subscription. Projects inherit that gate and cannot reopen it locally.
func (s *Server) subscriptionGloballyDisabled(rawURL string) bool {
	sharedLock := s.sharedSourceLock()
	sharedLock.RLock()
	defer sharedLock.RUnlock()
	shared := s.sharedSourceConfig()
	return shared != nil && !shared.SubscriptionEnabled(rawURL)
}

// patchProjectSubscriptionEnabled pauses or restores one subscription for the
// current project only. The shared catalog is left untouched, so sibling
// projects keep their own state, and a subscription the catalog closed stays
// closed here too.
//
// A close applied this way is a manual one: it survives every refresh and can
// only be lifted by another explicit toggle. Subscriptions closed by the
// traffic/expiry rule are managed by the subscription manager instead and
// reopen on their own once a refresh shows them usable again.
func (s *Server) patchProjectSubscriptionEnabled(rawURL string, enabled bool) error {
	if !s.hasProjectScope() {
		return errors.New("当前没有项目作用域")
	}
	if s.cfgSrc == nil {
		return errors.New("配置管理未启用")
	}
	if enabled && s.subscriptionGloballyDisabled(rawURL) {
		return errors.New("订阅已在全局关闭，请先在全局视图开启")
	}
	if s.subRefresher != nil {
		// The running subscription manager owns the pause state: it persists it,
		// rewrites the project's node file and applies the change to the live
		// node pool without waiting for a restart.
		if err := s.subRefresher.SetSubscriptionEnabled(rawURL, enabled); err != nil {
			return err
		}
	}
	s.cfgMu.Lock()
	// Mirror the same intent onto the config instance the settings API writes
	// through, so a later settings save cannot resurrect the previous state.
	s.cfgSrc.SetSubscriptionEnabled(rawURL, enabled)
	var saveErr error
	if s.subRefresher == nil {
		// Without a running subscription manager the project config is the only
		// owner of the new state, so it has to be persisted here.
		saveErr = s.cfgSrc.SaveSettings()
	}
	s.cfgMu.Unlock()
	if saveErr != nil {
		return fmt.Errorf("保存订阅状态失败: %w", saveErr)
	}
	return nil
}

// resolveSubscriptionProjectMembership splits every known project into the ones
// that should receive rawURL and the ones that should be kept away from it. The
// requested list is authoritative, so projects that load all subscriptions are
// explicitly excluded when they are not part of the selection.
func (s *Server) resolveSubscriptionProjectMembership(requested []string) (include, exclude []string, err error) {
	if s.projects == nil {
		return nil, nil, errors.New("项目管理未启用")
	}
	known := make(map[string]struct{})
	order := make([]string, 0)
	for _, project := range s.projects.ListProjects() {
		known[project.ID] = struct{}{}
		order = append(order, project.ID)
	}
	wanted := make(map[string]struct{}, len(requested))
	for _, id := range requested {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := known[id]; !ok {
			return nil, nil, fmt.Errorf("项目 %q 不存在", id)
		}
		wanted[id] = struct{}{}
	}
	for _, id := range order {
		if _, ok := wanted[id]; ok {
			include = append(include, id)
			continue
		}
		exclude = append(exclude, id)
	}
	return include, exclude, nil
}

func (s *Server) setCurrentProjectNodeIncluded(node config.NodeConfig, included bool) error {
	return s.setCurrentProjectNodesIncluded([]config.NodeConfig{node}, included)
}

func (s *Server) setCurrentProjectNodesIncluded(nodes []config.NodeConfig, included bool) error {
	if !s.hasProjectScope() || s.cfgSrc == nil {
		return nil
	}
	nodeIDs := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if node.NodeKey() == "" {
			return errors.New("节点缺少稳定标识")
		}
		nodeIDs = append(nodeIDs, node.StateID())
	}
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	previous := append([]string(nil), s.cfgSrc.ExcludedNodes...)
	previousPriorities := config.CloneNodePriorityOverrides(s.cfgSrc.NodePriorityOverrides)
	for _, nodeID := range nodeIDs {
		if included {
			s.cfgSrc.ExcludedNodes = removeStringValue(s.cfgSrc.ExcludedNodes, nodeID)
		} else {
			s.cfgSrc.ExcludedNodes = appendUniqueString(s.cfgSrc.ExcludedNodes, nodeID)
			delete(s.cfgSrc.NodePriorityOverrides, nodeID)
		}
	}
	if err := s.cfgSrc.SaveSettings(); err != nil {
		s.cfgSrc.ExcludedNodes = previous
		s.cfgSrc.NodePriorityOverrides = previousPriorities
		return fmt.Errorf("保存项目节点关联: %w", err)
	}
	return nil
}

// quarantineTarget pairs a runtime node tag with the stable node identity that
// the project config uses to remember manual quarantine ("小黑屋") decisions.
type quarantineTarget struct {
	tag string
	id  string
}

// resolveQuarantineTargets maps runtime node tags onto their stable node
// identities. Tags that this project's runtime does not know are reported back
// so the caller can surface a per-node error instead of failing the whole call.
func (s *Server) resolveQuarantineTargets(tags []string) ([]quarantineTarget, map[string]string) {
	failures := make(map[string]string)
	if s.mgr == nil {
		for _, tag := range tags {
			if tag = strings.TrimSpace(tag); tag != "" {
				failures[tag] = "节点运行时未就绪"
			}
		}
		return nil, failures
	}
	byTag := make(map[string]Snapshot)
	for _, snapshot := range s.mgr.Snapshot() {
		byTag[snapshot.Tag] = snapshot
	}
	targets := make([]quarantineTarget, 0, len(tags))
	seen := make(map[string]struct{}, len(tags))
	for _, tag := range tags {
		tag = strings.TrimSpace(tag)
		if tag == "" {
			continue
		}
		if _, duplicate := seen[tag]; duplicate {
			continue
		}
		seen[tag] = struct{}{}
		snapshot, ok := byTag[tag]
		if !ok {
			failures[tag] = "节点不存在"
			continue
		}
		if snapshot.ID == "" {
			failures[tag] = "节点缺少稳定标识"
			continue
		}
		targets = append(targets, quarantineTarget{tag: tag, id: snapshot.ID})
	}
	return targets, failures
}

// setCurrentProjectQuarantine persists the manual quarantine state of the
// current project and mirrors it onto the live runtime.
//
// Quarantine ("小黑屋") is deliberately separate from the failure blacklist: it
// is always a manual action, it is stored in that project's own YAML (never in
// the shared catalog, so every project keeps an independent black room), it
// never expires on its own, and it never touches blacklist counters. When the
// persisted write fails the in-memory list is rolled back and no runtime flag
// is changed, so config and runtime never disagree.
func (s *Server) setCurrentProjectQuarantine(tags []string, quarantined bool) (map[string]string, error) {
	failures := make(map[string]string)
	if !s.hasProjectScope() || s.cfgSrc == nil {
		return failures, errors.New("小黑屋仅适用于具体项目")
	}
	targets, resolveFailures := s.resolveQuarantineTargets(tags)
	for tag, reason := range resolveFailures {
		failures[tag] = reason
	}
	if len(targets) == 0 {
		if len(failures) > 0 {
			return failures, nil
		}
		return failures, errors.New("没有可操作的节点")
	}

	s.cfgMu.Lock()
	previous := append([]string(nil), s.cfgSrc.QuarantinedNodes...)
	for _, target := range targets {
		if quarantined {
			s.cfgSrc.QuarantineNode(target.id)
		} else {
			s.cfgSrc.ReleaseQuarantinedNode(target.id)
		}
	}
	if err := s.cfgSrc.SaveSettings(); err != nil {
		s.cfgSrc.QuarantinedNodes = previous
		s.cfgMu.Unlock()
		return failures, fmt.Errorf("保存项目小黑屋状态: %w", err)
	}
	s.cfgMu.Unlock()

	for _, target := range targets {
		if err := s.mgr.SetQuarantined(target.tag, quarantined); err != nil {
			failures[target.tag] = err.Error()
		}
	}
	return failures, nil
}

// releaseNodes is the explicit user action for both timed and permanent bans.
// Persist removal of permanent bans before clearing runtime restrictions; an
// automatic blacklist expiry must continue to leave quarantine untouched.
func (s *Server) releaseNodes(tags []string) map[string]string {
	failures := make(map[string]string)
	quarantineTags := make([]string, 0)
	for _, tag := range tags {
		if s.mgr == nil {
			failures[tag] = "节点运行时未就绪"
			continue
		}
		entry, err := s.mgr.entry(tag)
		if err != nil {
			failures[tag] = err.Error()
			continue
		}
		entry.mu.RLock()
		id, quarantined := entry.info.ID, entry.quarantined
		entry.mu.RUnlock()
		if s.hasProjectScope() {
			s.cfgMu.RLock()
			quarantined = quarantined || (s.cfgSrc != nil && s.cfgSrc.NodeQuarantined(id))
			s.cfgMu.RUnlock()
		}
		if quarantined {
			quarantineTags = append(quarantineTags, tag)
		}
	}
	if len(quarantineTags) > 0 {
		quarantineFailures, err := s.setCurrentProjectQuarantine(quarantineTags, false)
		for _, tag := range quarantineTags {
			if err != nil {
				failures[tag] = err.Error()
			} else if reason, failed := quarantineFailures[tag]; failed {
				failures[tag] = reason
			}
		}
	}
	for _, tag := range tags {
		if _, failed := failures[tag]; failed {
			continue
		}
		if err := s.mgr.Release(tag); err != nil {
			failures[tag] = err.Error()
		}
	}
	return failures
}

func (s *Server) reloadCurrentProjectSources(ctx context.Context) error {
	if !s.hasProjectScope() {
		return nil
	}
	return s.projects.ReloadProjectSources(ctx, s.projectID)
}

func (s *Server) reloadSharedSources(ctx context.Context, response map[string]any) {
	if s.projects == nil {
		return
	}
	if err := s.projects.ReloadSharedSources(ctx); err != nil {
		response["shared_reload_error"] = err.Error()
		return
	}
	response["shared_reloaded"] = true
}

func (s *Server) configLock(projectID string) *sync.RWMutex {
	s.projectConfigMu.Lock()
	defer s.projectConfigMu.Unlock()
	if lock := s.projectConfigMap[projectID]; lock != nil {
		return lock
	}
	lock := &sync.RWMutex{}
	s.projectConfigMap[projectID] = lock
	return lock
}

func (s *Server) probeGate(projectID string) *atomic.Bool {
	s.projectProbeMu.Lock()
	defer s.projectProbeMu.Unlock()
	if gate := s.projectProbeGate[projectID]; gate != nil {
		return gate
	}
	gate := &atomic.Bool{}
	s.projectProbeGate[projectID] = gate
	return gate
}

func (s *Server) probeStop(projectID string) *probeCancelState {
	s.projectProbeMu.Lock()
	defer s.projectProbeMu.Unlock()
	if state := s.projectProbeStop[projectID]; state != nil {
		return state
	}
	state := &probeCancelState{}
	s.projectProbeStop[projectID] = state
	return state
}

func (s *Server) handleProjects(w http.ResponseWriter, r *http.Request) {
	if s.projects == nil {
		w.WriteHeader(http.StatusNotImplemented)
		writeJSON(w, map[string]any{"error": "项目管理未启用"})
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, map[string]any{
			"default_project": s.projects.DefaultProjectID(),
			"items":           s.projects.ListProjects(),
			"port_hints":      s.projects.ProjectPortHints(),
		})
	case http.MethodPost:
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "project.create",
			Scope:     "workspace",
			Exclusive: true,
			Message:   "正在创建项目",
		}, (*Server).handleProjects) {
			return
		}
		var request ProjectCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		created, err := s.projects.CreateProject(r.Context(), request)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		w.WriteHeader(http.StatusCreated)
		writeJSON(w, created)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

type globalDashboardSnapshot struct {
	System          systemUsage            `json:"system"`
	SystemError     string                 `json:"system_error,omitempty"`
	RunningProjects int                    `json:"running_projects"`
	TotalProjects   int                    `json:"total_projects"`
	TotalNodes      int                    `json:"total_nodes"`
	HealthyNodes    int                    `json:"healthy_nodes"`
	UnhealthyNodes  int                    `json:"unhealthy_nodes"`
	Projects        []ProjectHealthSummary `json:"projects"`
}

const (
	globalDashboardTelemetryInterval = 1 * time.Second
	globalDashboardSummaryInterval   = 10 * time.Second
)

func (s *Server) currentGlobalDashboardSummary() globalDashboardSnapshot {
	projects := s.projects.ProjectHealthSummaries()
	result := globalDashboardSnapshot{
		TotalProjects: len(projects),
		Projects:      projects,
	}
	for _, project := range projects {
		if project.Status == "running" {
			result.RunningProjects++
		}
	}
	// Global node status belongs to the shared catalog. Project summaries can
	// contain the same shared subscription nodes for every project, so summing
	// them here multiplies the global count by the number of projects.
	if binding, err := s.projects.SharedCatalog(); err == nil && binding.Monitor != nil {
		nodes := binding.Monitor.SnapshotVisible()
		result.TotalNodes = len(nodes)
		for _, node := range nodes {
			if node.InitialCheckDone && node.Available && !node.Blacklisted {
				result.HealthyNodes++
			}
			if node.Blacklisted || (node.InitialCheckDone && !node.Available) {
				result.UnhealthyNodes++
			}
		}
	}
	return result
}

func (s *Server) updateGlobalSystemUsage(result *globalDashboardSnapshot) {
	result.System = systemUsage{}
	result.SystemError = ""
	if s.systemUsage == nil {
		result.SystemError = "系统资源监控未初始化"
		return
	}
	usage, err := s.systemUsage.sample()
	if err != nil {
		result.SystemError = err.Error()
		return
	}
	result.System = usage
}

func (s *Server) currentGlobalDashboardSnapshot() globalDashboardSnapshot {
	result := s.currentGlobalDashboardSummary()
	s.updateGlobalSystemUsage(&result)
	return result
}

func (s *Server) handleGlobalDashboard(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if s.projects == nil {
		w.WriteHeader(http.StatusNotImplemented)
		writeJSON(w, map[string]any{"error": "项目管理未启用"})
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		writeJSON(w, map[string]any{"error": "当前连接不支持实时监控"})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	snapshot := s.currentGlobalDashboardSnapshot()
	send := func(includeSummary bool) bool {
		payload := map[string]any{"system": snapshot.System}
		if snapshot.SystemError != "" {
			payload["system_error"] = snapshot.SystemError
		}
		if includeSummary {
			payload["running_projects"] = snapshot.RunningProjects
			payload["total_projects"] = snapshot.TotalProjects
			payload["total_nodes"] = snapshot.TotalNodes
			payload["healthy_nodes"] = snapshot.HealthyNodes
			payload["unhealthy_nodes"] = snapshot.UnhealthyNodes
			payload["projects"] = snapshot.Projects
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}
	if !send(true) {
		return
	}

	lastSummaryUpdate := time.Now()
	ticker := time.NewTicker(globalDashboardTelemetryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case tickedAt := <-ticker.C:
			includeSummary := false
			if tickedAt.Sub(lastSummaryUpdate) >= globalDashboardSummaryInterval {
				snapshot = s.currentGlobalDashboardSummary()
				lastSummaryUpdate = tickedAt
				includeSummary = true
			}
			s.updateGlobalSystemUsage(&snapshot)
			if !send(includeSummary) {
				return
			}
		}
	}
}

func (s *Server) handleSystemSettings(w http.ResponseWriter, r *http.Request) {
	if s.projects == nil {
		w.WriteHeader(http.StatusNotImplemented)
		writeJSON(w, map[string]any{"error": "项目管理未启用"})
		return
	}
	switch r.Method {
	case http.MethodGet:
		settings := s.projects.SystemSettings()
		writeJSON(w, map[string]any{
			"management": map[string]any{
				"enabled":  settings.Management.Enabled,
				"listen":   settings.Management.Listen,
				"password": settings.Management.Password,
			},
			"proxy": map[string]any{
				"enabled":     settings.Proxy.Enabled,
				"url":         settings.Proxy.URL,
				"test_target": settings.LatencyTest.Target, // compatibility with earlier clients
			},
			"latency_test": map[string]any{
				"enabled": settings.LatencyTest.EnabledOrDefault(),
				// The stored value, not the effective one: the panel keeps it in
				// the input so the switch can be turned back on without retyping.
				"target": settings.LatencyTest.Target,
			},
			"log": settings.Log,
			"ui": map[string]any{
				"refresh_interval": settings.UI.RefreshInterval,
			},
		})
	case http.MethodPut:
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "system.settings.update",
			Scope:     "workspace",
			Exclusive: true,
			Message:   "正在保存系统设置",
		}, (*Server).handleSystemSettings) {
			return
		}
		previous := s.projects.SystemSettings()
		settings := SystemSettings{LatencyTest: config.LatencyTestConfig{Target: previous.LatencyTest.Target}}
		if err := json.NewDecoder(r.Body).Decode(&settings); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		if settings.LatencyTest.Enabled == nil {
			settings.LatencyTest.Enabled = previous.LatencyTest.Enabled
		}
		// Older panels send both fields even when the user edited only one.
		// Use the legacy edit when the canonical value is absent or unchanged.
		if legacy := settings.Proxy.LegacyTestTarget; legacy != nil {
			if strings.TrimSpace(settings.LatencyTest.Target) == previous.LatencyTest.Target {
				settings.LatencyTest.Target = *legacy
			}
			settings.Proxy.LegacyTestTarget = nil
		}
		if err := s.projects.UpdateSystemSettings(r.Context(), settings); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		// The subscription proxy is read on every refresh, so it applies
		// immediately; only the management listener and the log sink still
		// require a restart.
		writeJSON(w, map[string]any{"message": "系统设置已保存", "need_restart": systemSettingsNeedRestart(previous, settings)})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// systemSettingsNeedRestart reports whether the saved settings only take effect
// after a process restart. The subscription proxy and the latency target are
// applied to the live runtimes, so they never require one. Fields the client
// leaves out are treated as unchanged rather than as an empty value.
func systemSettingsNeedRestart(previous, next SystemSettings) bool {
	if previous.Management.Listen != strings.TrimSpace(next.Management.Listen) {
		return true
	}
	if previous.Management.Password != next.Management.Password {
		return true
	}
	if next.Management.Enabled != nil && !equalOptionalBool(previous.Management.Enabled, next.Management.Enabled) {
		return true
	}
	if next.Log.Output != previous.Log.Output {
		return true
	}
	if next.Log.File != "" && next.Log.File != previous.Log.File {
		return true
	}
	if next.Log.MaxSize > 0 && next.Log.MaxSize != previous.Log.MaxSize {
		return true
	}
	if next.Log.MaxBackups >= 0 && next.Log.MaxBackups != previous.Log.MaxBackups {
		return true
	}
	if next.Log.MaxAge >= 0 && next.Log.MaxAge != previous.Log.MaxAge {
		return true
	}
	return next.Log.Compress != previous.Log.Compress
}

func equalOptionalBool(left, right *bool) bool {
	if left == nil || right == nil {
		// An omitted flag means "keep the current value".
		return true
	}
	return *left == *right
}

// handleSystemProxyTest dials the system proxy and reports whether it can
// reach the test target. The body may carry an unsaved address so an operator
// can verify a proxy before committing it to the system settings.
func (s *Server) handleSystemProxyTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		URL    string `json:"url"`
		Target string `json:"target"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "请求格式错误"})
		return
	}
	proxyURL := strings.TrimSpace(req.URL)
	target := strings.TrimSpace(req.Target)
	if s.projects != nil {
		settings := s.projects.SystemSettings()
		if proxyURL == "" {
			proxyURL = settings.Proxy.EffectiveURL()
		}
		if target == "" {
			target = settings.LatencyTest.Target
		}
	}
	if proxyURL == "" {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "未配置代理地址"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	writeJSON(w, config.TestProxyConnectivity(ctx, proxyURL, target, 15*time.Second))
}

func (s *Server) handleSystemPorts(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	// Get system-wide port usage
	systemPorts, err := config.GetSystemPortsInUse()
	if err != nil {
		log.Printf("获取系统端口占用失败: %v", err)
		// Don't fail the request, just return empty list
		systemPorts = []config.SystemPortInfo{}
	}

	writeJSON(w, map[string]any{
		"system_ports": systemPorts,
	})
}

func (s *Server) handleProjectRoute(w http.ResponseWriter, r *http.Request) {
	if s.projects == nil {
		w.WriteHeader(http.StatusNotImplemented)
		writeJSON(w, map[string]any{"error": "项目管理未启用"})
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/projects/")
	parts := strings.SplitN(path, "/", 2)
	projectID, err := url.PathUnescape(parts[0])
	if err != nil || strings.TrimSpace(projectID) == "" {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "项目 ID 无效"})
		return
	}
	if len(parts) == 1 || parts[1] == "" {
		if r.Method == http.MethodPatch || r.Method == http.MethodDelete {
			if s.enqueueAsyncMutation(w, r, TaskSpec{
				Kind:      "project.update",
				ProjectID: projectID,
				Resource:  "project:" + projectID,
				Message:   "正在更新项目",
			}, func(taskServer *Server, ww http.ResponseWriter, rr *http.Request) {
				taskServer.handleProjectItem(ww, rr, projectID)
			}) {
				return
			}
		}
		s.handleProjectItem(w, r, projectID)
		return
	}
	actionOrAPI := parts[1]
	if actionOrAPI == "start" || actionOrAPI == "stop" || actionOrAPI == "reload" ||
		actionOrAPI == "cooldown" || actionOrAPI == "release" {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		actionMessages := map[string]string{
			"start":    "启动项目",
			"stop":     "停止项目",
			"reload":   "重载项目",
			"cooldown": "冷却项目",
			"release":  "释放项目冷却",
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "project." + actionOrAPI,
			ProjectID: projectID,
			Resource:  "project:" + projectID,
			Message:   "正在" + actionMessages[actionOrAPI],
		}, (*Server).handleProjectRoute) {
			return
		}
		var actionErr error
		switch actionOrAPI {
		case "start":
			actionErr = s.projects.StartProject(r.Context(), projectID)
		case "stop":
			actionErr = s.projects.StopProject(r.Context(), projectID)
		case "reload":
			actionErr = s.projects.ReloadProject(r.Context(), projectID)
		case "cooldown":
			actionErr = s.projects.CooldownProject(r.Context(), projectID)
		case "release":
			actionErr = s.projects.ReleaseProject(r.Context(), projectID)
		}
		if actionErr != nil {
			w.WriteHeader(http.StatusConflict)
			writeJSON(w, map[string]any{"error": actionErr.Error()})
			return
		}
		actionMessage := map[string]string{
			"start":    "项目已启动",
			"stop":     "项目已停止",
			"reload":   "项目已重新加载",
			"cooldown": "项目已进入冷却，自动探测已暂停",
			"release":  "项目已退出冷却，自动探测已恢复",
		}
		writeJSON(w, map[string]any{"message": actionMessage[actionOrAPI]})
		return
	}

	binding, err := s.projects.Project(projectID)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}
	scoped := s.scopedProject(binding)
	request := r.Clone(r.Context())
	clonedURL := *r.URL
	clonedURL.Path = "/api/" + actionOrAPI
	clonedURL.RawPath = ""
	request.URL = &clonedURL
	runtimeProjectMux(scoped).ServeHTTP(w, request)
}

func (s *Server) handleProjectItem(w http.ResponseWriter, r *http.Request, projectID string) {
	switch r.Method {
	case http.MethodGet:
		for _, project := range s.projects.ListProjects() {
			if project.ID == projectID {
				writeJSON(w, project)
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
		writeJSON(w, map[string]any{"error": "项目不存在"})
	case http.MethodPatch:
		var request ProjectUpdateRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		updated, err := s.projects.UpdateProject(r.Context(), projectID, request)
		if err != nil {
			w.WriteHeader(http.StatusConflict)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, updated)
	case http.MethodDelete:
		deleteData := false
		if raw := strings.TrimSpace(r.URL.Query().Get("delete_data")); raw != "" {
			var err error
			deleteData, err = strconv.ParseBool(raw)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": "delete_data 必须是 true 或 false"})
				return
			}
		}
		result, err := s.projects.DeleteProjectWithData(r.Context(), projectID, deleteData)
		if err != nil {
			w.WriteHeader(http.StatusConflict)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, result)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func runtimeProjectMux(s *Server) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/settings", s.handleSettings)
	mux.HandleFunc("/api/nodes", s.handleNodes)
	mux.HandleFunc("/api/nodes/online", s.handleOnlineNodes)
	mux.HandleFunc("/api/nodes/by-port", s.handleNodeByPort)
	mux.HandleFunc("/api/upstreams", s.handleUpstreams)
	mux.HandleFunc("/api/upstreams/candidates", s.handleUpstreamCandidates)
	mux.HandleFunc("/api/upstreams/test", s.handleUpstreamTest)
	mux.HandleFunc("/api/nodes/config", s.handleConfigNodes)
	mux.HandleFunc("/api/nodes/config/", s.handleConfigNodeItem)
	mux.HandleFunc("/api/nodes/import", s.handleNodeImport)
	mux.HandleFunc("/api/nodes/probe-all", s.handleProbeAll)
	mux.HandleFunc("/api/nodes/probe-cancel", s.handleProbeCancel)
	mux.HandleFunc("/api/nodes/batch", s.handleNodeBatch)
	mux.HandleFunc("/api/nodes/", s.handleNodeAction)
	mux.HandleFunc("/api/debug", s.handleDebug)
	mux.HandleFunc("/api/export", s.handleExport)
	mux.HandleFunc("/api/subscription/status", s.handleSubscriptionStatus)
	mux.HandleFunc("/api/subscription/refresh", s.handleSubscriptionRefresh)
	mux.HandleFunc("/api/subscription/config", s.handleSubscriptionConfig)
	mux.HandleFunc("/api/subscriptions", s.handleSubscriptions)
	mux.HandleFunc("/api/subscriptions/settings", s.handleSubscriptionSettings)
	mux.HandleFunc("/api/subscriptions/refresh", s.handleManagedSubscriptionRefresh)
	mux.HandleFunc("/api/sticky/fixed-node", s.handleStickyNode)
	mux.HandleFunc("/api/pool/fixed-node", s.handleStickyNode)
	mux.HandleFunc("/api/reload", s.handleReload)
	mux.HandleFunc("/api/traffic/calendar", s.handleTrafficCalendar)
	mux.HandleFunc("/api/traffic", s.handleTraffic)
	mux.HandleFunc("/api/logs", s.handleLogs)
	return mux
}

// SetSubscriptionRefresher sets the subscription refresher for API endpoints.
func (s *Server) SetSubscriptionRefresher(sr SubscriptionRefresher) {
	if s != nil {
		s.subRefresher = sr
	}
}

// SetNodeManager enables config-node CRUD endpoints.
func (s *Server) SetNodeManager(nm NodeManager) {
	if s != nil {
		s.nodeMgr = nm
	}
}

// SetConfig binds the persistable config object for settings API.
func (s *Server) SetConfig(cfg *config.Config) {
	if s == nil {
		return
	}
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	// Preserve subscription config from previous cfgSrc if new config has none
	if cfg != nil && s.cfgSrc != nil {
		if len(cfg.Subscriptions) == 0 && len(s.cfgSrc.Subscriptions) > 0 {
			cfg.Subscriptions = s.cfgSrc.Subscriptions
		}
		if cfg.SubscriptionRefresh.Interval == 0 && s.cfgSrc.SubscriptionRefresh.Interval > 0 {
			cfg.SubscriptionRefresh = s.cfgSrc.SubscriptionRefresh
		}
	}
	s.cfgSrc = cfg
	if cfg != nil {
		s.cfg.ExternalIP = cfg.ExternalIP
		s.cfg.ProbeTarget = cfg.ProbeTargetOrDefault()
		s.cfg.ProbeInterval = cfg.ProbeIntervalOrDefault()
		s.cfg.ProbeTimeout = cfg.ProbeTimeoutOrDefault()
		s.cfg.SkipCertVerify = cfg.SkipCertVerify
		// Sync probe concurrency to the manager so periodic health checks pick
		// up WebUI changes after a reload (batch probes read it per request).
		if s.mgr != nil {
			s.mgr.SetStickyNode(cfg.Sticky.FixedNode)
			s.mgr.SetProbeConcurrency(cfg.ProbeConcurrencyOrDefault())
			s.mgr.SetProbeSchedule(cfg.ProbeIntervalOrDefault(), cfg.ProbeTimeoutOrDefault())
			// Re-derive the probe destination and strict-TLS mode so changes to
			// probe_target / skip_cert_verify take effect on the long-lived
			// manager without a full process restart.
			s.mgr.SetProbeTarget(cfg.ProbeTargetOrDefault(), cfg.SkipCertVerify)
		}
		// Sync proxy credentials based on mode
		if cfg.Mode == "multi-port" || cfg.Mode == "hybrid" {
			s.cfg.ProxyUsername = cfg.MultiPort.Username
			s.cfg.ProxyPassword = cfg.MultiPort.Password
		} else {
			s.cfg.ProxyUsername = cfg.Listener.Username
			s.cfg.ProxyPassword = cfg.Listener.Password
		}
	}
}

// getSettings returns current dynamic settings (thread-safe).
func (s *Server) getSettings() (externalIP, probeTarget string, skipCertVerify bool, logCfg config.LogConfig) {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	logCfg = config.LogConfig{}
	if s.cfgSrc != nil {
		logCfg = s.cfgSrc.Log
	}
	return s.cfg.ExternalIP, s.cfg.ProbeTarget, s.cfg.SkipCertVerify, logCfg
}

// currentProbeConcurrency returns the probe concurrency from the live config,
// clamped to a safe range. Read per batch-probe request so WebUI changes apply
// after a reload without restarting the process.
func (s *Server) currentProbeConcurrency() int64 {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	if s.cfgSrc != nil {
		return int64(s.cfgSrc.ProbeConcurrencyOrDefault())
	}
	return 32
}

func (s *Server) currentProbeTimeout() time.Duration {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	if s.cfgSrc != nil {
		return s.cfgSrc.ProbeTimeoutOrDefault()
	}
	if s.cfg.ProbeTimeout > 0 {
		return s.cfg.ProbeTimeout
	}
	return 110 * time.Second
}

// updateSettings updates the in-memory dynamic settings. The settings handler
// persists once after applying the extended fields from the same request.
func (s *Server) updateSettings(externalIP, probeTarget string, skipCertVerify bool, logCfg *config.LogConfig) error {
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()

	s.cfg.ExternalIP = externalIP
	s.cfg.ProbeTarget = probeTarget
	s.cfg.SkipCertVerify = skipCertVerify

	if s.cfgSrc == nil {
		return errors.New("配置存储未初始化")
	}

	s.cfgSrc.ExternalIP = externalIP
	s.cfgSrc.Probe.Target = probeTarget
	s.cfgSrc.SkipCertVerify = skipCertVerify

	if logCfg != nil {
		s.cfgSrc.Log.Output = logCfg.Output
		if logCfg.MaxSize > 0 {
			s.cfgSrc.Log.MaxSize = logCfg.MaxSize
		}
		if logCfg.MaxBackups > 0 {
			s.cfgSrc.Log.MaxBackups = logCfg.MaxBackups
		}
		if logCfg.MaxAge > 0 {
			s.cfgSrc.Log.MaxAge = logCfg.MaxAge
		}
		s.cfgSrc.Log.Compress = logCfg.Compress
	}

	return nil
}

// Start launches the HTTP server.
func (s *Server) Start(ctx context.Context) {
	if s == nil || s.srv == nil {
		return
	}
	if s.tasks != nil {
		s.tasks.Start(ctx)
	}
	s.logger.Printf("正在启动监控服务，监听地址：%s", s.cfg.Listen)
	go func() {
		if err := s.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Printf("❌ 监控服务错误: %v", err)
		}
	}()
	// Give server a moment to start and check for immediate errors
	time.Sleep(100 * time.Millisecond)
	s.logger.Printf("✅ 监控服务已启动：http://%s", s.cfg.Listen)

	go func() {
		<-ctx.Done()
		s.Shutdown(context.Background())
	}()
}

// Shutdown stops the server gracefully.
func (s *Server) Shutdown(ctx context.Context) {
	if s == nil || s.srv == nil {
		return
	}
	if s.systemUsage != nil {
		s.systemUsage.close()
	}
	_ = s.srv.Shutdown(ctx)
	if s.tasks != nil {
		s.tasks.Close()
	}
}

// handleIndex serves the single-page WebUI. It is registered on "/", which
// net/http treats as a catch-all for every path no other pattern matches, so
// unknown paths must be rejected explicitly: without this, /favicon.ico and any
// mistyped URL answered 200 with the SPA HTML instead of 404, which made
// missing resources look like they existed.
func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/", "/index.html":
	default:
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write(indexHTML)
}

// handleAsset serves a file from the embedded assets directory. Only plain file
// names are accepted: nested paths and traversal segments are rejected, so the
// handler cannot be used to probe the rest of the embedded tree.
func (s *Server) handleAsset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/assets/")
	if name == "" || strings.ContainsAny(name, `/\`) || strings.Contains(name, "..") {
		http.NotFound(w, r)
		return
	}
	serveEmbeddedAsset(w, r, name)
}

func (s *Server) handleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	// 返回全量节点，前端据此按状态统计（健康/拉黑/异常）并展示可解封的拉黑节点。
	// 之前只返回 SnapshotFiltered(true)，导致 dashboard 的拉黑/异常计数恒为 0，
	// 且拉黑节点不出现在表格里、无法解封。
	allNodes := s.mgr.SnapshotVisible()
	s.annotateSuccessMetrics(allNodes, time.Now())
	totalNodes := len(allNodes)
	nodeViews := s.snapshotNodeViews(allNodes)
	usage, usageErr := s.trafficUsage()
	if usageErr == nil {
		for i := range nodeViews {
			value := usage.Nodes[nodeViews[i].ID]
			nodeViews[i].Usage = &value
		}
	}

	sweepActive, sweepDone, sweepTotal, sweepOK, sweepFail := s.mgr.ProbeSweepProgress()
	s.cfgMu.RLock()
	stickyEnabled := s.cfgSrc != nil && s.cfgSrc.Sticky.Enabled
	s.cfgMu.RUnlock()
	payload := map[string]any{
		"nodes":          nodeViews,
		"total_nodes":    totalNodes,
		"sticky_node":    s.mgr.StickyNode(),
		"sticky_enabled": stickyEnabled,
		"entry_exits":    s.mgr.EntryExits(),
		"probe_sweep": map[string]any{
			"active":    sweepActive,
			"done":      sweepDone,
			"total":     sweepTotal,
			"available": sweepOK,
			"failed":    sweepFail,
		},
	}
	if usageErr != nil {
		payload["usage_error"] = usageErr.Error()
	}
	writeJSON(w, payload)
}

// handleOnlineNodes returns a compact, automation-friendly list of nodes that
// are currently verified online and eligible for routing.
func (s *Server) handleOnlineNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	nodes := make([]map[string]any, 0)
	for _, snap := range s.mgr.SnapshotFiltered(true) {
		nodes = append(nodes, map[string]any{
			"tag":                snap.Tag,
			"name":               snap.Name,
			"mode":               snap.Mode,
			"listen_address":     snap.ListenAddress,
			"port":               snap.Port,
			"latency_ms":         snap.LastLatencyMs,
			"ip":                 snap.IP,
			"region":             snap.Region,
			"country":            snap.Country,
			"active_connections": snap.ActiveConnections,
		})
	}
	writeJSON(w, map[string]any{
		"count":       len(nodes),
		"sticky_node": s.mgr.StickyNode(),
		"entry_exits": s.mgr.EntryExits(),
		"nodes":       nodes,
	})
}

// handleNodeByPort resolves the node currently associated with a proxy entry
// port. Shared pool entries use the most recent successful exit recorded by
// the pool; multi-port entries resolve directly from the node's assigned port.
func (s *Server) handleNodeByPort(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	port, err := strconv.Atoi(strings.TrimSpace(r.URL.Query().Get("port")))
	if err != nil || port < 1 || port > 65535 {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "端口必须是 1 到 65535 之间的整数"})
		return
	}

	wantedPort := uint16(port)
	snapshots := s.mgr.SnapshotVisible()
	entryExits := s.mgr.EntryExits()

	// Shared pool and sticky entries record the most recent successful exit.
	if tag, ok := entryExits[wantedPort]; ok {
		for _, snap := range snapshots {
			if snap.Tag == tag {
				writeJSON(w, map[string]any{
					"port":        wantedPort,
					"tag":         snap.Tag,
					"source":      "entry_exit",
					"node":        snap,
					"entry_exits": entryExits,
				})
				return
			}
		}
	}

	// In multi-port or hybrid mode each node owns its assigned port. Do not
	// apply this fallback to pool mode, where every node reports the shared
	// listener port but no node is current until a request succeeds.
	for _, snap := range snapshots {
		if (snap.Mode == "multi-port" || snap.Mode == "hybrid") && snap.Port == wantedPort {
			writeJSON(w, map[string]any{
				"port":        wantedPort,
				"tag":         snap.Tag,
				"source":      "node_port",
				"node":        snap,
				"entry_exits": entryExits,
			})
			return
		}
	}

	// A shared port may not have served a successful request yet. Treat that
	// state as an empty result rather than an HTTP error for polling clients.
	writeJSON(w, map[string]any{})
}

func (s *Server) handleStickyNode(w http.ResponseWriter, r *http.Request) {
	if s.catalogOnly && r.Method != http.MethodGet {
		w.WriteHeader(http.StatusConflict)
		writeJSON(w, map[string]any{"error": "全局目录不能修改节点运行状态"})
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, map[string]any{"tag": s.mgr.StickyNode()})
	case http.MethodPut, http.MethodDelete:
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "node.sticky.update",
			ProjectID: s.projectID,
			Message:   "正在更新固定出口",
		}, (*Server).handleStickyNode) {
			return
		}
		tag := ""
		if r.Method == http.MethodPut {
			var req struct {
				Tag string `json:"tag"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": "请求格式错误"})
				return
			}
			tag = strings.TrimSpace(req.Tag)
		}
		if tag != "" {
			found := false
			for _, snap := range s.mgr.SnapshotVisible() {
				if snap.Tag == tag {
					found = true
					break
				}
			}
			if !found {
				w.WriteHeader(http.StatusNotFound)
				writeJSON(w, map[string]any{"error": "节点不存在或属于已关闭订阅"})
				return
			}
		}

		s.cfgMu.Lock()
		if s.cfgSrc == nil {
			s.cfgMu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			writeJSON(w, map[string]any{"error": "配置管理未启用"})
			return
		}
		s.cfgSrc.Sticky.FixedNode = tag
		s.cfgSrc.Pool.FixedNode = ""
		if err := s.cfgSrc.SaveSettings(); err != nil {
			s.cfgMu.Unlock()
			w.WriteHeader(http.StatusInternalServerError)
			writeJSON(w, map[string]any{"error": fmt.Sprintf("保存固定节点失败: %v", err)})
			return
		}
		s.cfgMu.Unlock()
		s.mgr.SetStickyNode(tag)
		writeJSON(w, map[string]any{"tag": tag, "message": "固定出口已更新"})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleDebug(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	snapshots := s.mgr.SnapshotVisible()
	s.annotateSuccessMetrics(snapshots, time.Now())
	var totalCalls, totalSuccess int64
	debugNodes := make([]map[string]any, 0, len(snapshots))
	for _, snap := range snapshots {
		totalCalls += snap.SuccessCount + int64(snap.FailureCount)
		totalSuccess += snap.SuccessCount
		debugNodes = append(debugNodes, map[string]any{
			"tag":                  snap.Tag,
			"name":                 snap.Name,
			"mode":                 snap.Mode,
			"port":                 snap.Port,
			"ip":                   snap.IP,
			"region":               snap.Region,
			"country":              snap.Country,
			"failure_count":        snap.FailureCount,
			"success_count":        snap.SuccessCount,
			"recent_success_count": snap.RecentSuccessCount,
			"recent_attempts":      snap.RecentAttempts,
			"recent_last_at":       snap.RecentLastAt,
			"success_metrics":      snap.SuccessMetrics,
			"dial_latency_ms":      snap.DialLatencyMS,
			"max_connections":      snap.MaxConnections,
			"recovering":           snap.Recovering,
			"active_connections":   snap.ActiveConnections,
			"last_latency_ms":      snap.LastLatencyMs,
			"last_probed_at":       snap.LastProbedAt,
			"last_success":         snap.LastSuccess,
			"last_failure":         snap.LastFailure,
			"last_error":           snap.LastError,
			"last_trace_at":        snap.LastTraceAt,
			"last_trace_error":     snap.LastTraceError,
			"blacklisted":          snap.Blacklisted,
			"timeline":             snap.Timeline,
		})
	}
	var successRate float64
	if totalCalls > 0 {
		successRate = float64(totalSuccess) / float64(totalCalls) * 100
	}
	writeJSON(w, map[string]any{
		"nodes":         debugNodes,
		"total_calls":   totalCalls,
		"total_success": totalSuccess,
		"success_rate":  successRate,
	})
}

func (s *Server) handleNodeAction(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/nodes/"), "/")
	if len(parts) < 1 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	tag := parts[0]
	if tag == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	action := ""
	if len(parts) > 1 {
		action = parts[1]
	}
	// 全局目录只允许「探测」和「取出口位置」这两个只读诊断动作，
	// 它们不改动节点的运行状态。
	if s.catalogOnly && action != "probe" && action != "trace" {
		w.WriteHeader(http.StatusConflict)
		writeJSON(w, map[string]any{"error": "全局目录只允许探测节点，不能修改节点运行状态"})
		return
	}
	switch action {
	case "probe":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:              "node.probe",
			Message:           "正在探测节点 " + tag,
			SkipWorkspaceLock: true,
		}, (*Server).handleNodeAction) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.currentProbeTimeout())
		defer cancel()
		result, err := s.mgr.ProbeWithResult(ctx, tag)
		latencyMs := int64(-1)
		if result.ConnectivityOK {
			latencyMs = result.Latency.Milliseconds()
		}
		if latencyMs == 0 && result.Latency > 0 {
			latencyMs = 1 // Round up sub-millisecond latencies to 1ms
		}
		payload := map[string]any{
			"message":            "探测成功",
			"healthy":            err == nil,
			"latency_ms":         latencyMs,
			"connectivity_ok":    result.ConnectivityOK,
			"connectivity_error": result.ConnectivityError,
			"trace_ok":           result.TraceOK,
			"trace_ip":           result.IP,
			"trace_region":       result.Region,
			"trace_country":      result.Country,
			"trace_error":        result.TraceError,
			"trace_attempts":     result.TraceAttempts,
		}
		if err != nil {
			payload["message"] = "探测未通过"
			payload["error"] = err.Error()
			w.WriteHeader(http.StatusBadRequest)
		}
		writeJSON(w, payload)
	case "trace":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:              "node.trace",
			Message:           "正在获取节点出口位置 " + tag,
			SkipWorkspaceLock: true,
		}, (*Server).handleNodeAction) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.currentProbeTimeout())
		defer cancel()
		result, err := s.mgr.TraceNode(ctx, tag)
		payload := map[string]any{
			"tag":            tag,
			"message":        "出口位置已更新",
			"trace_ok":       result.TraceOK,
			"trace_ip":       result.IP,
			"trace_region":   result.Region,
			"trace_country":  result.Country,
			"trace_error":    result.TraceError,
			"trace_attempts": result.TraceAttempts,
		}
		if err != nil {
			payload["message"] = "出口位置获取失败"
			payload["error"] = err.Error()
			w.WriteHeader(http.StatusBadRequest)
		}
		writeJSON(w, payload)
	case "release":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:              "node.release",
			Message:           "正在解除节点拉黑状态",
			SkipWorkspaceLock: true,
		}, (*Server).handleNodeAction) {
			return
		}
		if reason, failed := s.releaseNodes([]string{tag})[tag]; failed {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": reason})
			return
		}
		writeJSON(w, map[string]any{"tag": tag, "message": "已解封"})
	case "blacklist":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:              "node.blacklist",
			Message:           "正在拉黑节点",
			SkipWorkspaceLock: true,
		}, (*Server).handleNodeAction) {
			return
		}
		// Prefer the configured pool.blacklist_duration over the default.
		defaultDuration := 30 * time.Minute
		s.cfgMu.RLock()
		if s.cfgSrc != nil && s.cfgSrc.Pool.BlacklistDuration > 0 {
			defaultDuration = s.cfgSrc.Pool.BlacklistDuration
		}
		s.cfgMu.RUnlock()
		var req struct {
			Duration string `json:"duration"` // e.g. "1h", "24h", "30m"
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		if req.Duration == "" {
			req.Duration = defaultDuration.String()
		}
		duration, err := time.ParseDuration(req.Duration)
		if err != nil || duration <= 0 {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "拉黑时长格式无效"})
			return
		}
		if err := s.mgr.ManualBlacklist(tag, duration); err != nil {
			w.WriteHeader(http.StatusNotFound)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, map[string]any{"tag": tag, "duration": duration.String(), "message": fmt.Sprintf("已拉黑 %s", duration)})
	case "quarantine", "unquarantine":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		// 小黑屋只存在于具体项目里：全局目录和单配置模式没有项目边界，
		// 因此直接拒绝，避免出现一份“谁都不是”的小黑屋。
		if !s.hasProjectScope() {
			w.WriteHeader(http.StatusConflict)
			writeJSON(w, map[string]any{"error": "小黑屋仅适用于具体项目，全局目录不支持"})
			return
		}
		quarantined := action == "quarantine"
		taskMessage := "正在将节点关进小黑屋"
		if !quarantined {
			taskMessage = "正在将节点移出小黑屋"
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:              "node." + action,
			Message:           taskMessage,
			SkipWorkspaceLock: true,
		}, (*Server).handleNodeAction) {
			return
		}
		failures, err := s.setCurrentProjectQuarantine([]string{tag}, quarantined)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		if reason, failed := failures[tag]; failed {
			w.WriteHeader(http.StatusNotFound)
			writeJSON(w, map[string]any{"error": reason})
			return
		}
		response := map[string]any{"tag": tag, "quarantined": quarantined}
		if quarantined {
			response["message"] = "已关进小黑屋，需手动释放"
		} else {
			response["message"] = "已释放出小黑屋"
		}
		writeJSON(w, response)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// handleProbeAll probes all nodes in batches and returns results via SSE
func (s *Server) handleProbeAll(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	// Set SSE headers
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "当前连接不支持 SSE", http.StatusInternalServerError)
		return
	}

	// Only one batch probe-all may run at a time. A second concurrent request
	// would multiply total in-flight probes (each request bounds itself, but
	// not the others), so reject it cleanly instead.
	if !s.probeAllInFlight.CompareAndSwap(false, true) {
		busy, _ := json.Marshal(map[string]any{"type": "error", "message": "批量探测已在进行中，请稍候"})
		fmt.Fprintf(w, "data: %s\n\n", busy)
		flusher.Flush()
		return
	}
	baseCtx, baseCancel := context.WithCancel(r.Context())
	if s.probeCancel != nil {
		s.probeCancel.set(baseCancel)
	}
	defer func() {
		if s.probeCancel != nil {
			s.probeCancel.clear()
		}
		baseCancel()
		s.probeAllInFlight.Store(false)
	}()

	// Get all nodes
	snapshots := s.mgr.SnapshotVisible()
	total := len(snapshots)
	if total == 0 {
		emptyData, _ := json.Marshal(map[string]any{"type": "complete", "total": 0, "success": 0, "failed": 0})
		fmt.Fprintf(w, "data: %s\n\n", emptyData)
		flusher.Flush()
		return
	}

	// Send start event
	startData, _ := json.Marshal(map[string]any{"type": "start", "total": total})
	fmt.Fprintf(w, "data: %s\n\n", startData)
	flusher.Flush()

	// Read concurrency from the live config so WebUI changes take effect after
	// a reload (no process restart required). A fresh semaphore is created per
	// request to avoid mutating a shared one while probes are in flight.
	concurrency := s.currentProbeConcurrency()
	sem := semaphore.NewWeighted(concurrency)

	// Create context with a timeout scaled to node count and concurrency so that
	// large inventories (e.g. thousands of nodes) are not cut off. Each probe
	// still has its own configured deadline; here we bound the total wall time as
	// ceil(total / concurrency) * perProbe + slack, which is the expected
	// completion time given the semaphore. We deliberately do NOT cap this below
	// the estimate: a shorter deadline would cancel still-queued probes and
	// report reachable nodes as failures (which can then blacklist them). The
	// client can still abort early by closing the SSE connection (r.Context()).
	perProbe := s.currentProbeTimeout()
	batches := (int64(total) + concurrency - 1) / concurrency
	totalTimeout := time.Duration(batches)*perProbe + 30*time.Second
	if totalTimeout < 2*time.Minute {
		totalTimeout = 2 * time.Minute
	}
	if totalTimeout > 30*time.Minute && s.logger != nil {
		s.logger.Printf("⚠️  批量探测节点数较多(%d, 并发%d)，预计最长耗时约 %s", total, concurrency, totalTimeout.Round(time.Second))
	}
	ctx, cancel := context.WithTimeout(baseCtx, totalTimeout)
	defer cancel()

	// Probe all nodes with semaphore control
	type probeResult struct {
		tag             string
		name            string
		latency         int64
		err             string
		connectivityErr string
		traceErr        string
		traceAttempts   int
	}
	results := make(chan probeResult, total)
	var wg sync.WaitGroup

	// Launch probes with semaphore control
	for _, snap := range snapshots {
		wg.Add(1)
		go func(snap Snapshot) {
			defer wg.Done()

			// Acquire semaphore permit
			if err := sem.Acquire(ctx, 1); err != nil {
				results <- probeResult{
					tag:  snap.Tag,
					name: snap.Name,
					err:  "探测已取消: " + err.Error(),
				}
				return
			}
			defer sem.Release(1)

			// Execute probe
			probeCtx, probeCancel := context.WithTimeout(ctx, perProbe)
			defer probeCancel()

			probe, err := s.mgr.ProbeWithResult(probeCtx, snap.Tag)
			latency := int64(-1)
			if probe.ConnectivityOK {
				latency = probe.Latency.Milliseconds()
				if latency == 0 && probe.Latency > 0 {
					latency = 1
				}
			}
			if err != nil {
				results <- probeResult{
					tag:             snap.Tag,
					name:            snap.Name,
					latency:         latency,
					err:             err.Error(),
					connectivityErr: probe.ConnectivityError,
					traceErr:        probe.TraceError,
					traceAttempts:   probe.TraceAttempts,
				}
			} else {
				results <- probeResult{
					tag:             snap.Tag,
					name:            snap.Name,
					latency:         latency,
					err:             "",
					connectivityErr: probe.ConnectivityError,
					traceErr:        probe.TraceError,
					traceAttempts:   probe.TraceAttempts,
				}
			}
		}(snap)
	}

	// Wait for all probes to complete
	go func() {
		wg.Wait()
		close(results)
	}()

	// Collect results
	successCount := 0
	failedCount := 0
	traceSuccessCount := 0
	traceFailedCount := 0
	count := 0

	for result := range results {
		if ctx.Err() != nil {
			continue
		}
		count++
		if result.err != "" {
			failedCount++
		} else {
			successCount++
		}
		if result.traceAttempts > 0 {
			if result.traceErr != "" {
				traceFailedCount++
			} else {
				traceSuccessCount++
			}
		}

		status := "success"
		if result.err != "" {
			status = "error"
		}

		eventPayload := map[string]any{
			"type":               "progress",
			"tag":                result.tag,
			"name":               result.name,
			"latency":            result.latency,
			"status":             status,
			"error":              result.err,
			"connectivity_error": result.connectivityErr,
			"trace_error":        result.traceErr,
			"trace_attempts":     result.traceAttempts,
			"current":            count,
			"total":              total,
			"progress":           float64(count) / float64(total) * 100,
		}
		eventData, _ := json.Marshal(eventPayload)
		fmt.Fprintf(w, "data: %s\n\n", eventData)
		flusher.Flush()
	}

	if ctx.Err() != nil {
		cancelledData, _ := json.Marshal(map[string]any{
			"type": "cancelled", "total": total, "current": count,
			"success": successCount, "failed": failedCount,
		})
		fmt.Fprintf(w, "data: %s\n\n", cancelledData)
		flusher.Flush()
		return
	}

	// Send complete event
	completeData, _ := json.Marshal(map[string]any{
		"type":          "complete",
		"total":         total,
		"success":       successCount,
		"failed":        failedCount,
		"trace_success": traceSuccessCount,
		"trace_failed":  traceFailedCount,
	})
	fmt.Fprintf(w, "data: %s\n\n", completeData)
	flusher.Flush()
}

func (s *Server) handleProbeCancel(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	cancelled := false
	if s.probeCancel != nil && s.probeCancel.cancelCurrent() {
		cancelled = true
	}
	if s.mgr != nil && s.mgr.CancelProbeSweep() {
		cancelled = true
	}
	message := "当前没有正在进行的探测"
	if cancelled {
		message = "已发送取消探测请求"
	}
	writeJSON(w, map[string]any{"cancelled": cancelled, "message": message})
}

// handleNodeBatch handles batch operations on multiple nodes
func (s *Server) handleNodeBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Action   string   `json:"action"`   // "probe", "release", "blacklist", "quarantine", "unquarantine"
		Tags     []string `json:"tags"`     // 节点标签列表
		Duration string   `json:"duration"` // 拉黑时长，仅用于 blacklist 操作
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "请求格式错误"})
		return
	}

	if len(req.Tags) == 0 {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "节点列表不能为空"})
		return
	}

	if req.Action != "probe" && s.catalogOnly {
		w.WriteHeader(http.StatusConflict)
		writeJSON(w, map[string]any{"error": "全局目录只允许探测节点，不能修改节点运行状态"})
		return
	}

	switch req.Action {
	case "probe":
		s.handleBatchProbe(w, r, req.Tags)
	case "release":
		s.handleBatchRelease(w, r, req.Tags)
	case "blacklist":
		s.handleBatchBlacklist(w, r, req.Tags, req.Duration)
	case "quarantine":
		s.handleBatchQuarantine(w, r, req.Tags, true)
	case "unquarantine":
		s.handleBatchQuarantine(w, r, req.Tags, false)
	default:
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "不支持的操作: " + req.Action})
	}
}

// handleBatchProbe probes multiple nodes in parallel
func (s *Server) handleBatchProbe(w http.ResponseWriter, r *http.Request, tags []string) {
	if s.enqueueAsyncMutation(w, r, TaskSpec{
		Kind:              "node.batch.probe",
		Message:           fmt.Sprintf("正在批量探测 %d 个节点", len(tags)),
		SkipWorkspaceLock: true,
	}, func(taskServer *Server, ww http.ResponseWriter, rr *http.Request) {
		// Re-encode the request body for the task
		body := map[string]any{"action": "probe", "tags": tags}
		bodyBytes, _ := json.Marshal(body)
		rr.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		taskServer.handleNodeBatch(ww, rr)
	}) {
		return
	}

	// Set SSE headers
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "当前连接不支持 SSE", http.StatusInternalServerError)
		return
	}

	total := len(tags)
	startData, _ := json.Marshal(map[string]any{"type": "start", "total": total})
	fmt.Fprintf(w, "data: %s\n\n", startData)
	flusher.Flush()

	// Probe nodes with limited concurrency
	concurrency := s.currentProbeConcurrency()
	sem := semaphore.NewWeighted(concurrency)
	perProbe := s.currentProbeTimeout()

	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(total)*perProbe+30*time.Second)
	defer cancel()

	type probeResult struct {
		tag         string
		latency     int64
		healthy     bool
		err         string
		traceErr    string
		traceIP     string
		traceRegion string
	}

	results := make(chan probeResult, total)
	var wg sync.WaitGroup

	for _, tag := range tags {
		wg.Add(1)
		go func(tag string) {
			defer wg.Done()

			if err := sem.Acquire(ctx, 1); err != nil {
				results <- probeResult{tag: tag, err: "探测已取消"}
				return
			}
			defer sem.Release(1)

			probeCtx, probeCancel := context.WithTimeout(ctx, perProbe)
			defer probeCancel()

			result, err := s.mgr.ProbeWithResult(probeCtx, tag)
			latency := int64(-1)
			if result.ConnectivityOK {
				latency = result.Latency.Milliseconds()
				if latency == 0 && result.Latency > 0 {
					latency = 1
				}
			}

			errMsg := ""
			if err != nil {
				errMsg = err.Error()
			}

			results <- probeResult{
				tag:         tag,
				latency:     latency,
				healthy:     err == nil,
				err:         errMsg,
				traceErr:    result.TraceError,
				traceIP:     result.IP,
				traceRegion: result.Region,
			}
		}(tag)
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	successCount := 0
	failedCount := 0
	count := 0

	for result := range results {
		count++
		if result.healthy {
			successCount++
		} else {
			failedCount++
		}

		status := "success"
		if !result.healthy {
			status = "error"
		}

		eventPayload := map[string]any{
			"type":         "progress",
			"tag":          result.tag,
			"latency":      result.latency,
			"status":       status,
			"error":        result.err,
			"trace_ip":     result.traceIP,
			"trace_region": result.traceRegion,
			"current":      count,
			"total":        total,
			"progress":     float64(count) / float64(total) * 100,
		}
		eventData, _ := json.Marshal(eventPayload)
		fmt.Fprintf(w, "data: %s\n\n", eventData)
		flusher.Flush()
	}

	completeData, _ := json.Marshal(map[string]any{
		"type":    "complete",
		"total":   total,
		"success": successCount,
		"failed":  failedCount,
	})
	fmt.Fprintf(w, "data: %s\n\n", completeData)
	flusher.Flush()
}

// handleBatchRelease clears both timed and permanent bans for selected nodes.
func (s *Server) handleBatchRelease(w http.ResponseWriter, r *http.Request, tags []string) {
	if s.enqueueAsyncMutation(w, r, TaskSpec{
		Kind:              "node.batch.release",
		Message:           fmt.Sprintf("正在批量解封 %d 个节点", len(tags)),
		SkipWorkspaceLock: true,
	}, func(taskServer *Server, ww http.ResponseWriter, rr *http.Request) {
		body := map[string]any{"action": "release", "tags": tags}
		bodyBytes, _ := json.Marshal(body)
		rr.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		taskServer.handleNodeBatch(ww, rr)
	}) {
		return
	}

	successCount := 0
	failedCount := 0
	failures := s.releaseNodes(tags)

	for _, tag := range tags {
		if _, failed := failures[tag]; failed {
			failedCount++
		} else {
			successCount++
		}
	}

	response := map[string]any{
		"message": fmt.Sprintf("批量解封完成：成功 %d 个，失败 %d 个", successCount, failedCount),
		"success": successCount,
		"failed":  failedCount,
		"total":   len(tags),
	}

	if len(failures) > 0 {
		response["errors"] = failures
	}

	writeJSON(w, response)
}

// handleBatchBlacklist blacklists multiple nodes
func (s *Server) handleBatchBlacklist(w http.ResponseWriter, r *http.Request, tags []string, durationStr string) {
	if s.enqueueAsyncMutation(w, r, TaskSpec{
		Kind:              "node.batch.blacklist",
		Message:           fmt.Sprintf("正在批量拉黑 %d 个节点", len(tags)),
		SkipWorkspaceLock: true,
	}, func(taskServer *Server, ww http.ResponseWriter, rr *http.Request) {
		body := map[string]any{"action": "blacklist", "tags": tags, "duration": durationStr}
		bodyBytes, _ := json.Marshal(body)
		rr.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		taskServer.handleNodeBatch(ww, rr)
	}) {
		return
	}

	// Parse duration
	defaultDuration := 30 * time.Minute
	s.cfgMu.RLock()
	if s.cfgSrc != nil && s.cfgSrc.Pool.BlacklistDuration > 0 {
		defaultDuration = s.cfgSrc.Pool.BlacklistDuration
	}
	s.cfgMu.RUnlock()

	if durationStr == "" {
		durationStr = defaultDuration.String()
	}

	duration, err := time.ParseDuration(durationStr)
	if err != nil || duration <= 0 {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "拉黑时长格式无效"})
		return
	}

	successCount := 0
	failedCount := 0
	errors := make(map[string]string)

	for _, tag := range tags {
		if err := s.mgr.ManualBlacklist(tag, duration); err != nil {
			failedCount++
			errors[tag] = err.Error()
		} else {
			successCount++
		}
	}

	response := map[string]any{
		"message":  fmt.Sprintf("批量拉黑完成：成功 %d 个，失败 %d 个", successCount, failedCount),
		"success":  successCount,
		"failed":   failedCount,
		"total":    len(tags),
		"duration": duration.String(),
	}

	if len(errors) > 0 {
		response["errors"] = errors
	}

	writeJSON(w, response)
}

// handleBatchQuarantine changes only the current project's permanent ban state.
// The legacy unquarantine action remains available; the unified release action
// clears both permanent and timed bans.
func (s *Server) handleBatchQuarantine(w http.ResponseWriter, r *http.Request, tags []string, quarantined bool) {
	action := "quarantine"
	verb := "关进小黑屋"
	if !quarantined {
		action = "unquarantine"
		verb = "移出小黑屋"
	}
	if !s.hasProjectScope() {
		w.WriteHeader(http.StatusConflict)
		writeJSON(w, map[string]any{"error": "小黑屋仅适用于具体项目，全局目录不支持"})
		return
	}
	if s.enqueueAsyncMutation(w, r, TaskSpec{
		Kind:              "node.batch." + action,
		Message:           fmt.Sprintf("正在将 %d 个节点%s", len(tags), verb),
		SkipWorkspaceLock: true,
	}, func(taskServer *Server, ww http.ResponseWriter, rr *http.Request) {
		body := map[string]any{"action": action, "tags": tags}
		bodyBytes, _ := json.Marshal(body)
		rr.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		taskServer.handleNodeBatch(ww, rr)
	}) {
		return
	}

	failures, err := s.setCurrentProjectQuarantine(tags, quarantined)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}

	failedCount := len(failures)
	successCount := len(tags) - failedCount
	if successCount < 0 {
		successCount = 0
	}
	response := map[string]any{
		"message":     fmt.Sprintf("批量%s完成：成功 %d 个，失败 %d 个", verb, successCount, failedCount),
		"success":     successCount,
		"failed":      failedCount,
		"total":       len(tags),
		"quarantined": quarantined,
	}
	if failedCount > 0 {
		response["errors"] = failures
	}
	writeJSON(w, response)
}

func writeJSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}

const maxAsyncRequestBody = 32 << 20

// asyncPreferred treats long-running mutations as asynchronous by default.
// Clients that still need the historical request/response behaviour can add
// ?wait=true (or Prefer: wait). Prefer: respond-async and ?async=true are
// accepted explicitly as well, which makes the contract easy to use from
// generic HTTP clients.
func asyncPreferred(r *http.Request) bool {
	if r == nil {
		return false
	}
	query := r.URL.Query()
	if raw := strings.TrimSpace(query.Get("wait")); raw != "" {
		if value, err := strconv.ParseBool(raw); err == nil {
			return !value
		}
	}
	if raw := strings.TrimSpace(query.Get("async")); raw != "" {
		if value, err := strconv.ParseBool(raw); err == nil {
			return value
		}
	}
	prefer := strings.ToLower(r.Header.Get("Prefer"))
	if strings.Contains(prefer, "respond-async") {
		return true
	}
	if strings.Contains(prefer, "wait") {
		return false
	}
	return true
}

// enqueueAsyncMutation turns an existing JSON HTTP handler into a background
// task without duplicating its validation/business logic. The original handler
// is invoked with wait=true inside a bounded worker, and its response is stored
// in the task result. This keeps the synchronous path available for scripts
// while making the default API response a fast 202 Accepted.
func (s *Server) enqueueAsyncMutation(w http.ResponseWriter, r *http.Request, spec TaskSpec, handler scopedProjectHandler) bool {
	if s == nil || s.tasks == nil || r == nil || handler == nil || !asyncPreferred(r) {
		return false
	}

	body := []byte(nil)
	if r.Body != nil && r.Body != http.NoBody {
		var err error
		body, err = io.ReadAll(io.LimitReader(r.Body, maxAsyncRequestBody+1))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "读取请求体失败"})
			return true
		}
		if len(body) > maxAsyncRequestBody {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			writeJSON(w, map[string]any{"error": "请求体过大"})
			return true
		}
	}

	if spec.Scope == "" {
		if s.catalogOnly {
			spec.Scope = "global"
		} else if s.hasProjectScope() {
			spec.Scope = "project"
		} else {
			spec.Scope = "runtime"
		}
	}
	if spec.ProjectID == "" && s.hasProjectScope() {
		spec.ProjectID = s.projectID
	}
	if spec.Resource == "" && spec.ProjectID != "" {
		spec.Resource = "project:" + spec.ProjectID
	}

	// Preserve the complete URL (including scope, delete_global, etc.) while
	// forcing the nested invocation down the synchronous compatibility path.
	clonedURL := *r.URL
	query := clonedURL.Query()
	query.Set("wait", "true")
	query.Del("async")
	clonedURL.RawQuery = query.Encode()

	snapshot, err := s.tasks.Submit(TaskSpec{
		Kind:              spec.Kind,
		Scope:             spec.Scope,
		ProjectID:         spec.ProjectID,
		Resource:          spec.Resource,
		Exclusive:         spec.Exclusive,
		SkipWorkspaceLock: spec.SkipWorkspaceLock,
		Message:           spec.Message,
		Run: func(ctx context.Context, reporter *TaskReporter) (any, error) {
			reporter.Update(1, "正在执行", nil)
			taskServer, resolveErr := s.resolveTaskServer()
			if resolveErr != nil {
				return nil, resolveErr
			}
			request := r.Clone(context.WithValue(ctx, taskReporterKey, reporter))
			request.URL = &clonedURL
			request.Body = io.NopCloser(bytes.NewReader(body))
			request.ContentLength = int64(len(body))
			recorder := httptest.NewRecorder()
			handler(taskServer, recorder, request)
			result, runErr := captureAsyncHTTPResult(recorder)
			if runErr != nil {
				reporter.Update(100, "处理失败", result)
				return result, runErr
			}
			reporter.Update(100, "处理完成", result)
			return result, nil
		},
	})
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, ErrTaskQueueFull) {
			status = http.StatusTooManyRequests
		}
		w.WriteHeader(status)
		writeJSON(w, map[string]any{"error": err.Error()})
		return true
	}
	writeTaskAccepted(w, snapshot)
	return true
}

func (s *Server) resolveTaskServer() (*Server, error) {
	if s == nil || s.projects == nil {
		return s, nil
	}
	// A view already bound to a project or the shared catalog is already the
	// correct runtime, with its Manager/SubscriptionRefresher/NodeManager
	// pointed at the right binding. Re-scoping it would recurse through
	// scopedProject again and dereference a nil per-view map (historically
	// "assignment to entry in nil map" during subscription refreshes).
	if s.hasProjectScope() || s.catalogOnly {
		return s, nil
	}
	// The unscoped root server has no project binding to preserve, so the task
	// replays against it directly.
	return s, nil
}

type asyncHTTPResult struct {
	StatusCode  int    `json:"status_code"`
	ContentType string `json:"content_type,omitempty"`
	Data        any    `json:"data,omitempty"`
}

func captureAsyncHTTPResult(recorder *httptest.ResponseRecorder) (asyncHTTPResult, error) {
	if recorder == nil {
		return asyncHTTPResult{}, errors.New("后台操作没有返回结果")
	}
	status := recorder.Code
	if status == 0 {
		status = http.StatusOK
	}
	result := asyncHTTPResult{StatusCode: status, ContentType: recorder.Header().Get("Content-Type")}
	body := recorder.Body.Bytes()
	if len(body) > 4<<20 {
		body = body[:4<<20]
	}
	if len(bytes.TrimSpace(body)) > 0 {
		var data any
		if err := json.Unmarshal(body, &data); err == nil {
			result.Data = data
		} else {
			result.Data = string(body)
		}
	}
	if status >= http.StatusBadRequest {
		return result, asyncResultError(result.Data, fmt.Sprintf("后台操作失败（HTTP %d）", status))
	}
	if data, ok := result.Data.(map[string]any); ok {
		for _, key := range []string{"error", "reload_error", "shared_reload_error", "refresh_error", "sync_error"} {
			if message, ok := data[key].(string); ok && strings.TrimSpace(message) != "" {
				return result, errors.New(message)
			}
		}
	}
	return result, nil
}

func asyncResultError(data any, fallback string) error {
	if values, ok := data.(map[string]any); ok {
		if message, ok := values["error"].(string); ok && strings.TrimSpace(message) != "" {
			return errors.New(message)
		}
	}
	return errors.New(fallback)
}

func writeTaskAccepted(w http.ResponseWriter, snapshot TaskSnapshot) {
	statusURL := "/api/tasks/" + url.PathEscape(snapshot.ID)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Preference-Applied", "respond-async")
	w.Header().Set("Location", statusURL)
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"task_id":    snapshot.ID,
		"status":     snapshot.Status,
		"kind":       snapshot.Kind,
		"scope":      snapshot.Scope,
		"project_id": snapshot.ProjectID,
		"message":    snapshot.Message,
		"status_url": statusURL,
		"events_url": statusURL + "/events",
		"cancel_url": statusURL + "/cancel",
		"task":       snapshot,
	})
}

func (s *Server) handleTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if s.tasks == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"error": "后台任务未启用"})
		return
	}
	limit, _ := strconv.Atoi(strings.TrimSpace(r.URL.Query().Get("limit")))
	writeJSON(w, map[string]any{"tasks": s.tasks.List(limit)})
}

func (s *Server) handleTaskRoute(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/tasks/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "任务 ID 不能为空"})
		return
	}
	id, err := url.PathUnescape(parts[0])
	if err != nil || strings.TrimSpace(id) == "" {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "任务 ID 无效"})
		return
	}
	if s.tasks == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"error": "后台任务未启用"})
		return
	}
	if len(parts) == 1 {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		snapshot, getErr := s.tasks.Get(id)
		if getErr != nil {
			w.WriteHeader(http.StatusNotFound)
			writeJSON(w, map[string]any{"error": getErr.Error()})
			return
		}
		writeJSON(w, snapshot)
		return
	}
	switch parts[1] {
	case "cancel":
		if r.Method != http.MethodPost && r.Method != http.MethodDelete {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		snapshot, cancelErr := s.tasks.Cancel(id)
		if cancelErr != nil {
			w.WriteHeader(http.StatusNotFound)
			writeJSON(w, map[string]any{"error": cancelErr.Error()})
			return
		}
		writeJSON(w, snapshot)
	case "events":
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.handleTaskEvents(w, r, id)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *Server) handleTaskEvents(w http.ResponseWriter, r *http.Request, id string) {
	updates, unsubscribe, err := s.tasks.Subscribe(id)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}
	defer unsubscribe()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, ok := w.(http.Flusher)
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		writeJSON(w, map[string]any{"error": "当前连接不支持 SSE"})
		return
	}
	for {
		select {
		case snapshot, open := <-updates:
			if !open {
				return
			}
			data, marshalErr := json.Marshal(snapshot)
			if marshalErr != nil {
				return
			}
			if _, writeErr := fmt.Fprintf(w, "data: %s\n\n", data); writeErr != nil {
				return
			}
			flusher.Flush()
			if isTerminal(snapshot.Status) {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}

// withAuth 认证中间件，如果配置了密码则需要验证
func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 如果没有配置密码，直接放行
		if s.cfg.Password == "" {
			next(w, r)
			return
		}

		// 检查 Cookie 中的 session token
		cookie, err := r.Cookie("session_token")
		if err == nil && s.validateSession(cookie.Value) {
			next(w, r)
			return
		}

		// 检查 Authorization header (Bearer token)
		authHeader := r.Header.Get("Authorization")
		if authHeader != "" {
			token := strings.TrimPrefix(authHeader, "Bearer ")
			if s.validateSession(token) {
				next(w, r)
				return
			}
		}

		// 未授权
		w.WriteHeader(http.StatusUnauthorized)
		writeJSON(w, map[string]any{"error": "未授权，请先登录"})
	}
}

// handleAuth 处理登录认证
func (s *Server) handleAuth(w http.ResponseWriter, r *http.Request) {
	// 如果没有配置密码，直接返回成功（不需要token）
	if s.cfg.Password == "" {
		writeJSON(w, map[string]any{"message": "无需密码", "no_password": true})
		return
	}

	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Password string `json:"password"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "请求格式错误"})
		return
	}

	// 使用 constant-time 比较防止时序攻击
	if !secureCompareStrings(req.Password, s.cfg.Password) {
		// 添加随机延迟防止暴力破解
		time.Sleep(time.Duration(100+mathrand.Intn(200)) * time.Millisecond)
		w.WriteHeader(http.StatusUnauthorized)
		writeJSON(w, map[string]any{"error": "密码错误"})
		return
	}

	// 创建新会话
	session, err := s.createSession()
	if err != nil {
		s.logger.Printf("创建会话失败: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		writeJSON(w, map[string]any{"error": "服务器错误"})
		return
	}

	// 设置 HttpOnly Cookie
	http.SetCookie(w, &http.Cookie{
		Name:     "session_token",
		Value:    session.Token,
		Path:     "/",
		HttpOnly: true,
		Secure:   false, // 生产环境应启用 HTTPS 并设为 true
		SameSite: http.SameSiteStrictMode,
		MaxAge:   int(s.sessionTTL.Seconds()),
	})

	writeJSON(w, map[string]any{
		"message": "登录成功",
		"token":   session.Token,
	})
}

// handleExport 导出所有可用代理池节点的代理 URI，每行一个。
// query 参数:
//   - scheme=http   (默认)
//   - scheme=socks5
//   - scheme=all    (同时导出 HTTP 和 SOCKS5)
//
// 在 pool/hybrid 模式下，还会导出 Pool 代理池入口。
func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	scheme := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("scheme")))
	if scheme == "" {
		scheme = "http"
	}
	if scheme != "http" && scheme != "socks5" && scheme != "all" {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "协议无效，请使用 http、socks5 或 all"})
		return
	}

	// all=true 时导出全部节点（不论死活）；否则只导出初始检查通过的可用节点。
	includeAll := false
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("all"))) {
	case "1", "true", "yes":
		includeAll = true
	}
	var snapshots []Snapshot
	if includeAll {
		snapshots = s.mgr.SnapshotVisible()
	} else {
		snapshots = s.mgr.SnapshotFiltered(true)
	}
	var lines []string

	seen := make(map[string]bool)

	// 读取运行模式和监听配置
	s.cfgMu.RLock()
	mode := ""
	var listenerCfg config.ListenerConfig
	if s.cfgSrc != nil {
		mode = s.cfgSrc.Mode
		listenerCfg = s.cfgSrc.Listener
	}
	s.cfgMu.RUnlock()

	// Pool 代理池入口（pool 或 hybrid 模式）
	if (mode == "pool" || mode == "hybrid") && listenerCfg.Port > 0 {
		poolAddr := listenerCfg.Address
		if poolAddr == "" || poolAddr == "0.0.0.0" || poolAddr == "::" {
			if extIP, _, _, _ := s.getSettings(); extIP != "" {
				poolAddr = extIP
			}
		}
		var poolAuth string
		if listenerCfg.Username != "" && listenerCfg.Password != "" {
			poolAuth = fmt.Sprintf("%s:%s@", listenerCfg.Username, listenerCfg.Password)
		}
		lines = append(lines, "# Pool 代理池入口")
		poolHTTP := fmt.Sprintf("http://%s%s:%d", poolAuth, poolAddr, listenerCfg.Port)
		poolSocks := fmt.Sprintf("socks5://%s%s:%d", poolAuth, poolAddr, listenerCfg.Port)
		switch scheme {
		case "http":
			lines = append(lines, poolHTTP)
			seen[poolHTTP] = true
		case "socks5":
			lines = append(lines, poolSocks)
			seen[poolSocks] = true
		case "all":
			lines = append(lines, poolHTTP)
			seen[poolHTTP] = true
			lines = append(lines, poolSocks)
			seen[poolSocks] = true
		}
	}

	// Multi-port 独立节点
	if len(snapshots) > 0 && (mode == "hybrid" || mode == "multi-port" || mode == "") {
		lines = append(lines, "# Multi-port 独立节点")
	}
	for _, snap := range snapshots {
		// 只导出有监听地址和端口的节点
		if snap.ListenAddress == "" || snap.Port == 0 {
			continue
		}

		listenAddr := snap.ListenAddress
		if listenAddr == "0.0.0.0" || listenAddr == "::" {
			if extIP, _, _, _ := s.getSettings(); extIP != "" {
				listenAddr = extIP
			}
		}

		var authPart string
		if s.cfg.ProxyUsername != "" && s.cfg.ProxyPassword != "" {
			authPart = fmt.Sprintf("%s:%s@", s.cfg.ProxyUsername, s.cfg.ProxyPassword)
		}
		httpURI := fmt.Sprintf("http://%s%s:%d", authPart, listenAddr, snap.Port)
		socksURI := fmt.Sprintf("socks5://%s%s:%d", authPart, listenAddr, snap.Port)

		switch scheme {
		case "http":
			if !seen[httpURI] {
				lines = append(lines, httpURI)
				seen[httpURI] = true
			}
		case "socks5":
			if !seen[socksURI] {
				lines = append(lines, socksURI)
				seen[socksURI] = true
			}
		case "all":
			if !seen[httpURI] {
				lines = append(lines, httpURI)
				seen[httpURI] = true
			}
			if !seen[socksURI] {
				lines = append(lines, socksURI)
				seen[socksURI] = true
			}
		}
	}

	// 返回纯文本，每行一个 URI
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	filename := "proxy_pool.txt"
	if scheme == "socks5" {
		filename = "proxy_pool_socks5.txt"
	} else if scheme == "all" {
		filename = "proxy_pool_all.txt"
	}
	if includeAll {
		filename = "full_" + filename
	}
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%s", filename))
	_, _ = w.Write([]byte(strings.Join(lines, "\n")))
}

// handleSettings handles GET/PUT for dynamic settings (external_ip, probe_target, skip_cert_verify, log).
func (s *Server) handleSettings(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		extIP, probeTarget, skipCertVerify, logCfg := s.getSettings()

		// Read full config for extended fields
		s.cfgMu.RLock()
		cfg := s.cfgSrc
		s.cfgMu.RUnlock()

		resp := map[string]any{
			"external_ip":      extIP,
			"probe_target":     probeTarget,
			"skip_cert_verify": skipCertVerify,
			"log": map[string]any{
				"output":      logCfg.Output,
				"file":        logCfg.File,
				"max_size":    logCfg.MaxSize,
				"max_backups": logCfg.MaxBackups,
				"max_age":     logCfg.MaxAge,
				"compress":    logCfg.Compress,
			},
		}
		if cfg != nil {
			resp["mode"] = cfg.Mode
			resp["listener"] = map[string]any{
				"address":  cfg.Listener.Address,
				"port":     cfg.Listener.Port,
				"username": cfg.Listener.Username,
				"password": cfg.Listener.Password,
			}
			resp["multi_port"] = map[string]any{
				"address":   cfg.MultiPort.Address,
				"base_port": cfg.MultiPort.BasePort,
				"username":  cfg.MultiPort.Username,
				"password":  cfg.MultiPort.Password,
			}
			resp["pool"] = map[string]any{
				"mode":               cfg.Pool.Mode,
				"failure_threshold":  cfg.Pool.FailureThreshold,
				"blacklist_duration": cfg.Pool.BlacklistDuration.String(),
			}
			resp["sticky"] = map[string]any{
				"enabled":    cfg.Sticky.Enabled,
				"port":       cfg.Sticky.Port,
				"fixed_node": cfg.Sticky.FixedNode,
			}
			resp["management"] = map[string]any{
				"listen":            cfg.Management.Listen,
				"password":          cfg.Management.Password,
				"probe_concurrency": cfg.ProbeConcurrencyOrDefault(),
				"probe_interval":    cfg.ProbeIntervalOrDefault().String(),
				"probe_timeout":     cfg.ProbeTimeoutOrDefault().String(),
			}
		}
		writeJSON(w, resp)
	case http.MethodPut:
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "settings.update",
			Scope:     map[bool]string{true: "project", false: "workspace"}[s.hasProjectScope()],
			Resource:  map[bool]string{true: "project:" + s.projectID, false: ""}[s.hasProjectScope()],
			Exclusive: !s.hasProjectScope(),
			Message:   "正在保存运行设置",
		}, (*Server).handleSettings) {
			return
		}
		var req struct {
			ExternalIP     string `json:"external_ip"`
			ProbeTarget    string `json:"probe_target"`
			SkipCertVerify bool   `json:"skip_cert_verify"`
			Mode           string `json:"mode,omitempty"`
			Listener       *struct {
				Address  string `json:"address"`
				Port     uint16 `json:"port"`
				Username string `json:"username"`
				Password string `json:"password"`
			} `json:"listener,omitempty"`
			MultiPort *struct {
				Address  string `json:"address"`
				BasePort uint16 `json:"base_port"`
				Username string `json:"username"`
				Password string `json:"password"`
			} `json:"multi_port,omitempty"`
			Pool *struct {
				Mode              string `json:"mode"`
				FailureThreshold  int    `json:"failure_threshold"`
				BlacklistDuration string `json:"blacklist_duration"`
			} `json:"pool,omitempty"`
			Sticky *struct {
				Enabled bool   `json:"enabled"`
				Port    uint16 `json:"port"`
			} `json:"sticky,omitempty"`
			Management *struct {
				Listen           string `json:"listen"`
				Password         string `json:"password"`
				ProbeConcurrency int    `json:"probe_concurrency"`
				ProbeInterval    string `json:"probe_interval"`
				ProbeTimeout     string `json:"probe_timeout"`
			} `json:"management,omitempty"`
			Log *struct {
				Output     string `json:"output"`
				MaxSize    int    `json:"max_size"`
				MaxBackups int    `json:"max_backups"`
				MaxAge     int    `json:"max_age"`
				Compress   bool   `json:"compress"`
			} `json:"log"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}

		extIP := strings.TrimSpace(req.ExternalIP)
		probeTarget := strings.TrimSpace(req.ProbeTarget)
		var probeInterval, probeTimeout time.Duration
		if req.Management != nil {
			var err error
			if req.Management.ProbeInterval != "" {
				probeInterval, err = time.ParseDuration(req.Management.ProbeInterval)
				if err != nil || probeInterval <= 0 {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": "探测间隔格式无效"})
					return
				}
			}
			if req.Management.ProbeTimeout != "" {
				probeTimeout, err = time.ParseDuration(req.Management.ProbeTimeout)
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": "探测超时格式无效"})
					return
				}
				if err := config.ValidateProbeTimeout(probeTimeout); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": err.Error()})
					return
				}
			}
		}

		var logCfg *config.LogConfig
		if req.Log != nil && s.projects == nil {
			logCfg = &config.LogConfig{
				Output:     req.Log.Output,
				MaxSize:    req.Log.MaxSize,
				MaxBackups: req.Log.MaxBackups,
				MaxAge:     req.Log.MaxAge,
				Compress:   req.Log.Compress,
			}
		}

		if err := s.updateSettings(extIP, probeTarget, req.SkipCertVerify, logCfg); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}

		// Update extended settings, then persist the complete request once. Saving
		// before these assignments wrote stale values; ignoring this save error also
		// made the API report success even when config.yaml was unchanged.
		var saveErr error
		s.cfgMu.Lock()
		if s.cfgSrc != nil {
			if req.Mode != "" {
				s.cfgSrc.Mode = req.Mode
			}
			if req.Listener != nil {
				s.cfgSrc.Listener.Address = req.Listener.Address
				s.cfgSrc.Listener.Port = req.Listener.Port
				s.cfgSrc.Listener.Username = req.Listener.Username
				s.cfgSrc.Listener.Password = req.Listener.Password
			}
			if req.MultiPort != nil {
				s.cfgSrc.MultiPort.Address = req.MultiPort.Address
				s.cfgSrc.MultiPort.BasePort = req.MultiPort.BasePort
				s.cfgSrc.MultiPort.Username = req.MultiPort.Username
				s.cfgSrc.MultiPort.Password = req.MultiPort.Password
			}
			if req.Pool != nil {
				s.cfgSrc.Pool.Mode = req.Pool.Mode
				s.cfgSrc.Pool.FailureThreshold = req.Pool.FailureThreshold
				if req.Pool.BlacklistDuration != "" {
					if d, err := time.ParseDuration(req.Pool.BlacklistDuration); err == nil {
						s.cfgSrc.Pool.BlacklistDuration = d
					}
				}
			}
			if req.Sticky != nil {
				s.cfgSrc.Sticky.Enabled = req.Sticky.Enabled
				s.cfgSrc.Sticky.Port = req.Sticky.Port
			}
			if req.Management != nil {
				if s.projects == nil {
					s.cfgSrc.Management.Listen = req.Management.Listen
					s.cfgSrc.Management.Password = req.Management.Password
				}
				if req.Management.ProbeConcurrency > 0 {
					s.cfgSrc.Probe.Concurrency = req.Management.ProbeConcurrency
				}
				if probeInterval > 0 {
					s.cfgSrc.Probe.Interval = probeInterval
				}
				if probeTimeout > 0 {
					s.cfgSrc.Probe.Timeout = probeTimeout
				}
			}
			saveErr = s.cfgSrc.SaveSettings()
		} else {
			saveErr = errors.New("配置存储未初始化")
		}
		s.cfgMu.Unlock()
		if saveErr != nil {
			w.WriteHeader(http.StatusInternalServerError)
			writeJSON(w, map[string]any{"error": fmt.Sprintf("保存配置失败: %v", saveErr)})
			return
		}

		writeJSON(w, map[string]any{
			"message":          "设置已保存",
			"external_ip":      extIP,
			"probe_target":     probeTarget,
			"skip_cert_verify": req.SkipCertVerify,
			"need_reload":      true,
		})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// handleSubscriptionStatus returns the current subscription refresh status.
func (s *Server) handleSubscriptionStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	if s.subRefresher == nil {
		writeJSON(w, map[string]any{
			"enabled": false,
			"message": "订阅刷新未启用",
		})
		return
	}

	status := s.subRefresher.Status()
	configured := len(s.subRefresher.Subscriptions()) > 0
	writeJSON(w, map[string]any{
		"enabled":        configured,
		"last_refresh":   status.LastRefresh,
		"next_refresh":   status.NextRefresh,
		"node_count":     status.NodeCount,
		"last_error":     status.LastError,
		"sync_error":     status.LastSyncError,
		"refresh_count":  status.RefreshCount,
		"is_refreshing":  status.IsRefreshing,
		"nodes_modified": status.NodesModified,
	})
}

// handleSubscriptionRefresh triggers an immediate subscription refresh.
func (s *Server) handleSubscriptionRefresh(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	if s.subRefresher == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"error": "订阅刷新未启用"})
		return
	}
	if s.enqueueAsyncMutation(w, r, TaskSpec{
		Kind:    "subscription.refresh",
		Message: s.subscriptionRefreshMessage(),
	}, (*Server).handleSubscriptionRefresh) {
		return
	}

	if err := s.subRefresher.RefreshNow(); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}

	status := s.subRefresher.Status()
	writeJSON(w, map[string]any{
		"message":    "刷新成功",
		"node_count": status.NodeCount,
		"sync_error": status.LastSyncError,
	})
}

// handleSubscriptionConfig handles GET/PUT for subscription configuration.
func (s *Server) handleSubscriptionConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		writeJSON(w, s.subscriptionManagementPayload())
		return
	}
	if r.Method == http.MethodPut {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "请通过 /api/subscriptions 为每条订阅设置 auto_update 和 refresh_interval"})
		return
	}
	w.WriteHeader(http.StatusMethodNotAllowed)
}

type subscriptionMutationRequest struct {
	AutoUpdate      *bool             `json:"auto_update,omitempty"`
	RefreshInterval *string           `json:"refresh_interval,omitempty"`
	Priority        *int              `json:"priority,omitempty"`
	Upstream        *UpstreamMutation `json:"upstream,omitempty"`
	URL             string            `json:"url"`
	OriginalURL     string            `json:"original_url"`
	Enabled         *bool             `json:"enabled,omitempty"`
	DeleteGlobal    *bool             `json:"delete_global,omitempty"`
	SkipUnchanged   bool              `json:"skip_unchanged,omitempty"`
	Scope           string            `json:"scope,omitempty"`
	// Projects optionally binds a newly added global subscription to a specific
	// set of projects. A nil value leaves every project's membership untouched,
	// while a non-nil value is authoritative: listed projects are attached and
	// all others are explicitly detached. PATCH only adds the listed projects.
	Projects *[]string `json:"projects,omitempty"`
}

func validateSubscriptionURL(rawURL string) error {
	parsed, err := url.ParseRequestURI(rawURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("请输入有效的 HTTP/HTTPS 订阅地址")
	}
	return nil
}

func (s *Server) subscriptionConfigSnapshot() (urls []string, enabled bool, interval time.Duration) {
	sharedLock := s.sharedSourceLock()
	sharedLock.RLock()
	if shared := s.sharedSourceConfig(); shared != nil {
		urls = append([]string(nil), shared.Subscriptions...)
	}
	sharedLock.RUnlock()

	s.cfgMu.RLock()
	if s.cfgSrc != nil {
		enabled = s.cfgSrc.SubscriptionRefresh.Enabled
		interval = s.cfgSrc.SubscriptionRefresh.Interval
	}
	s.cfgMu.RUnlock()
	if interval <= 0 {
		interval = time.Hour
	}
	return
}

func (s *Server) effectiveSubscriptionURLs(urls []string) []string {
	effective := append([]string(nil), urls...)
	if !s.hasProjectScope() {
		return effective
	}
	s.cfgMu.RLock()
	if s.cfgSrc != nil {
		projectView := *s.cfgSrc
		projectView.Subscriptions = effective
		effective = projectView.EffectiveSubscriptions()
	}
	s.cfgMu.RUnlock()
	return effective
}

// subscriptionMembership carries an explicit project binding for a subscription
// that is being added to the shared catalog. A nil pointer means membership was
// not specified and no project file is touched.
type subscriptionMembership struct {
	url     string
	include []string
	exclude []string
}

func (s *Server) applySubscriptionConfig(urls []string, interval time.Duration, referenceOldURL, referenceNewURL string, membership *subscriptionMembership, upstream *UpstreamMutation, scheduleURL string, schedule *config.SubscriptionUpdateConfig) (resultErr error) {
	urls = append([]string(nil), urls...)
	var restoreRouting func() error
	if upstream != nil {
		controller, err := s.upstreamController()
		if err != nil {
			return err
		}
		restoreRouting, err = controller.SnapshotSubscriptionRouting()
		if err != nil {
			return err
		}
	}
	sharedLock := s.sharedSourceLock()
	sharedLock.Lock()
	shared := s.sharedSourceConfig()
	if shared == nil {
		sharedLock.Unlock()
		return errors.New("共享订阅配置未初始化")
	}
	previousURLs := append([]string(nil), shared.Subscriptions...)
	previousDisabled := append([]string(nil), shared.DisabledSubscriptions...)
	previousSchedules := config.CloneSubscriptionUpdates(shared.SubscriptionUpdates)
	defer func() {
		if resultErr == nil || restoreRouting == nil {
			return
		}
		sharedLock.Lock()
		shared.Subscriptions = previousURLs
		shared.DisabledSubscriptions = previousDisabled
		shared.SubscriptionUpdates = config.CloneSubscriptionUpdates(previousSchedules)
		restoreSharedErr := shared.SaveSettings()
		sharedLock.Unlock()
		resultErr = errors.Join(resultErr, restoreSharedErr, restoreRouting(), s.projects.ReloadSharedSources(context.Background()))
	}()
	shared.Subscriptions = urls
	if referenceOldURL != "" && referenceOldURL != referenceNewURL {
		wasDisabled := false
		for _, disabledURL := range previousDisabled {
			if disabledURL == referenceOldURL {
				wasDisabled = true
				break
			}
		}
		shared.SetSubscriptionEnabled(referenceOldURL, true)
		if referenceNewURL != "" && wasDisabled {
			shared.SetSubscriptionEnabled(referenceNewURL, false)
		}
	}
	if referenceOldURL != "" && referenceOldURL != referenceNewURL {
		if setting, ok := shared.SubscriptionUpdates[referenceOldURL]; ok && referenceNewURL != "" {
			shared.SubscriptionUpdates[referenceNewURL] = setting
		}
		delete(shared.SubscriptionUpdates, referenceOldURL)
	}
	if schedule != nil {
		if shared.SubscriptionUpdates == nil {
			shared.SubscriptionUpdates = make(map[string]config.SubscriptionUpdateConfig)
		}
		shared.SubscriptionUpdates[scheduleURL] = *schedule
	}
	shared.PruneSubscriptionUpdates()
	schedules := config.CloneSubscriptionUpdates(shared.SubscriptionUpdates)
	shared.PruneDisabledSubscriptions()
	if err := shared.SaveSettings(); err != nil {
		shared.Subscriptions = previousURLs
		shared.DisabledSubscriptions = previousDisabled
		shared.SubscriptionUpdates = config.CloneSubscriptionUpdates(previousSchedules)
		sharedLock.Unlock()
		return fmt.Errorf("保存共享订阅配置失败: %w", err)
	}
	sharedLock.Unlock()
	if s.subRefresher != nil {
		s.subRefresher.UpdateSchedules(schedules)
	}
	if referenceOldURL != "" && s.projects != nil {
		if err := s.projects.RewriteSharedSubscriptionReferences(referenceOldURL, referenceNewURL); err != nil {
			sharedLock.Lock()
			shared.Subscriptions = previousURLs
			shared.DisabledSubscriptions = previousDisabled
			shared.SubscriptionUpdates = config.CloneSubscriptionUpdates(previousSchedules)
			rollbackErr := shared.SaveSettings()
			sharedLock.Unlock()
			return errors.Join(fmt.Errorf("更新项目订阅关联失败: %w", err), rollbackErr)
		}
	}

	// Project membership is persisted after the catalog so a reload below picks
	// the new bindings up from disk.
	if membership != nil && s.projects != nil {
		if err := s.projects.ApplySharedSubscriptionMembership(membership.url, membership.include, membership.exclude); err != nil {
			sharedLock.Lock()
			shared.Subscriptions = previousURLs
			shared.DisabledSubscriptions = previousDisabled
			shared.SubscriptionUpdates = config.CloneSubscriptionUpdates(previousSchedules)
			rollbackErr := shared.SaveSettings()
			sharedLock.Unlock()
			return errors.Join(fmt.Errorf("绑定项目订阅失败: %w", err), rollbackErr)
		}
	}

	if upstream != nil {
		controller, err := s.upstreamController()
		if err != nil {
			return err
		}
		if err := controller.ApplyUpstreamMutation(context.Background(), *upstream); err != nil {
			return fmt.Errorf("前置代理设置失败，已尝试回滚订阅和项目配置: %w", err)
		}
	}
	// Both workspace and project edits reload definitions from the shared catalog.
	// A project only contacts the provider on an explicit refresh.
	if s.projects != nil {
		if s.catalogOnly && s.subRefresher != nil {
			s.subRefresher.UpdateConfig(urls, false, interval)
		}
		err := s.projects.ReloadSharedSources(context.Background())
		if err != nil && restoreRouting == nil {
			return &subscriptionReloadError{err}
		}
		return err
	}

	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	if s.cfgSrc == nil {
		return errors.New("配置管理未启用")
	}
	s.cfgSrc.Subscriptions = append([]string(nil), urls...)
	s.cfgSrc.SubscriptionUpdates = config.CloneSubscriptionUpdates(schedules)
	if err := s.cfgSrc.SaveSettings(); err != nil {
		return fmt.Errorf("保存配置失败: %w", err)
	}
	return nil
}

// The definition and project memberships are saved even if a runtime failed to reload.
type subscriptionReloadError struct{ error }

func projectUsesSubscription(settings ProjectRuntimeSettings, rawURL string) bool {
	for _, excludedURL := range settings.ExcludedSubscriptions {
		if strings.TrimSpace(excludedURL) == rawURL {
			return false
		}
	}
	if len(settings.SelectedSubscriptions) == 0 {
		return true
	}
	for _, selectedURL := range settings.SelectedSubscriptions {
		if strings.TrimSpace(selectedURL) == rawURL {
			return true
		}
	}
	return false
}

// subscriptionLifecycleClosed reports whether a status was set by the
// traffic/expiry rule rather than by a manual pause.
func subscriptionLifecycleClosed(status string) bool {
	return SubscriptionStatusCloseReason(status) != ""
}

// projectSubscriptionClosedStatuses returns, per subscription URL, the closed
// lifecycle status observed by any running project runtime. Project runtimes
// persist their own subscription state, so this recovers the reason after a
// restart even when the shared catalog has not refreshed its own copy yet.
func (s *Server) projectSubscriptionClosedStatuses() map[string]string {
	closed := make(map[string]string)
	if s.projects == nil {
		return closed
	}
	for _, project := range s.projects.ListProjects() {
		binding, err := s.projects.Project(project.ID)
		if err != nil || binding.SubscriptionRefresher == nil {
			continue
		}
		for _, item := range binding.SubscriptionRefresher.Subscriptions() {
			if subscriptionLifecycleClosed(item.Status) {
				closed[item.URL] = item.Status
			}
		}
	}
	return closed
}

// A project manual refresh supplies metadata for that project's toggle only.
func (s *Server) validateSubscriptionEnable(rawURL string, global bool) error {
	refresher := s.subRefresher
	if global && s.hasProjectScope() {
		catalog, err := s.projects.SharedCatalog()
		if err != nil {
			return err
		}
		refresher = catalog.SubscriptionRefresher
	}
	if refresher != nil {
		if reason := refresher.EnableBlockReason(rawURL); reason != "" {
			return fmt.Errorf("订阅已%s，无法开启，请先更新订阅", reason)
		}
	}
	return nil
}

func (s *Server) subscriptionUsageByURL(urls []string) map[string][]string {
	usage := make(map[string][]string, len(urls))
	if s.projects == nil {
		return usage
	}
	for _, project := range s.projects.ListProjects() {
		name := strings.TrimSpace(project.Name)
		if name == "" {
			name = project.ID
		}
		for _, rawURL := range urls {
			if projectUsesSubscription(project.Settings, rawURL) {
				usage[rawURL] = append(usage[rawURL], name)
			}
		}
	}
	return usage
}

// subscriptionNodeStats reports, per subscription URL, how many nodes have been
// probed and how many of those are currently valid (probe passed, not
// blacklisted). It powers the "有效节点/总节点" display on the subscription page.
type subscriptionNodeStats struct {
	valid  int
	probed int
}

func (s *Server) subscriptionNodeStatsIndex() map[string]subscriptionNodeStats {
	index := make(map[string]subscriptionNodeStats)
	if s.mgr == nil {
		return index
	}
	for _, snap := range s.mgr.SnapshotFiltered(false) {
		if snap.Source != string(config.NodeSourceSubscription) {
			continue
		}
		rawURL := snap.SubscriptionURL
		if rawURL == "" {
			continue
		}
		stats := index[rawURL]
		if snap.InitialCheckDone {
			stats.probed++
			if snap.Available && !snap.Blacklisted {
				stats.valid++
			}
		}
		index[rawURL] = stats
	}
	return index
}

func (s *Server) subscriptionManagementPayload() map[string]any {
	urls, _, _ := s.subscriptionConfigSnapshot()
	effectiveURLs := s.effectiveSubscriptionURLs(urls)
	items := make([]SubscriptionInfo, 0)
	globalItems := make([]SubscriptionInfo, 0, len(urls))
	status := SubscriptionStatus{}
	nodeStats := s.subscriptionNodeStatsIndex()
	if s.subRefresher != nil {
		items = s.subRefresher.Subscriptions()
		status = s.subRefresher.Status()
	} else {
		for _, rawURL := range effectiveURLs {
			sharedLock := s.sharedSourceLock()
			sharedLock.RLock()
			shared := s.sharedSourceConfig()
			subscriptionEnabled := shared == nil || shared.SubscriptionEnabled(rawURL)
			sharedLock.RUnlock()
			statusName := "pending"
			if !subscriptionEnabled {
				statusName = "disabled"
			}
			items = append(items, SubscriptionInfo{URL: rawURL, Status: statusName, Enabled: subscriptionEnabled})
		}
	}
	usage := s.subscriptionUsageByURL(urls)
	// Older catalog snapshots may lack lifecycle metadata. Fall back to project
	// state when explaining a global close.
	var projectClosed map[string]string
	if s.catalogOnly {
		projectClosed = s.projectSubscriptionClosedStatuses()
	}
	sharedLock := s.sharedSourceLock()
	sharedLock.RLock()
	shared := s.sharedSourceConfig()
	for index := range items {
		if shared != nil {
			setting := shared.SubscriptionUpdate(items[index].URL)
			items[index].AutoUpdate = setting.Enabled
			items[index].RefreshInterval = setting.Interval.String()
			items[index].Priority = 0
			if !setting.Enabled {
				items[index].NextRefresh = time.Time{}
			}
		}
		items[index].UsedByProjects = append([]string(nil), usage[items[index].URL]...)
		// The gate is derived from the metadata rather than from Status, because
		// a failed refresh replaces the visible status with "error" while the
		// traffic/expiry facts stay known.
		items[index].BlockReason = SubscriptionInactiveReason(items[index])
		// A close owned by the shared catalog is inherited by every project and
		// cannot be lifted locally. The project view names the owner instead of
		// showing a generic pause, and keeps its own toggle disabled.
		globalEnabled := shared == nil || shared.SubscriptionEnabled(items[index].URL)
		items[index].GlobalDisabled = !globalEnabled
		if s.catalogOnly {
			// The catalog runtime snapshot its config when it started, so its own
			// manager cannot report a close the shared list received later. The
			// shared config owns this scope, so it decides here; otherwise the
			// global view would keep offering a toggle that is already closed.
			items[index].Enabled = globalEnabled
			if !globalEnabled && !subscriptionLifecycleClosed(items[index].Status) {
				items[index].Status = "disabled"
			}
		}
		// Sync probe results onto the per-subscription node count. When no node
		// has been probed yet, ValidNodeCount stays 0 and the UI shows only the
		// total. A negative sentinel would be misleading, so 0 simply means
		// "not yet counted" here (and is indistinguishable from "zero valid"),
		// which the UI handles by showing total-only until probing starts.
		if stats, ok := nodeStats[items[index].URL]; ok {
			items[index].ValidNodeCount = stats.valid
			items[index].ProbedNodeCount = stats.probed
		}
	}
	// Build the runtime index after the decoration above, so the global list
	// inherits the corrections instead of a pre-correction copy.
	runtimeItems := make(map[string]SubscriptionInfo, len(items))
	if s.catalogOnly {
		for _, item := range items {
			runtimeItems[item.URL] = item
		}
	}
	for _, rawURL := range urls {
		item := SubscriptionInfo{
			ID:       subscriptionNameFromURL(rawURL),
			URL:      rawURL,
			Name:     subscriptionNameFromURL(rawURL),
			Status:   "not_in_project",
			Enabled:  shared == nil || shared.SubscriptionEnabled(rawURL),
			Included: false,
		}
		if runtimeItem, ok := runtimeItems[rawURL]; ok {
			item = runtimeItem
			if item.ID == "" {
				item.ID = subscriptionNameFromURL(rawURL)
			}
			if item.Name == "" {
				item.Name = subscriptionNameFromURL(rawURL)
			}
		}
		legacyClose := item.LastRefresh.IsZero() && shared != nil && shared.SubscriptionAutoDisabled(rawURL)
		if !item.Enabled {
			// Preserve expired/quota_exhausted so the panel can explain why the
			// subscription is closed and keep its enable toggle disabled.
			if !subscriptionLifecycleClosed(item.Status) {
				if status := projectClosed[rawURL]; legacyClose && status != "" {
					item.Status = status
				} else {
					item.Status = "disabled"
				}
			}
		}
		if legacyClose && item.BlockReason == "" {
			// The catalog may not have refreshed since a restart, so fall back to
			// the close a project runtime has already observed.
			item.BlockReason = SubscriptionStatusCloseReason(projectClosed[rawURL])
		}
		if shared != nil {
			setting := shared.SubscriptionUpdate(rawURL)
			item.AutoUpdate = setting.Enabled
			item.RefreshInterval = setting.Interval.String()
			item.Priority = 0
			if !setting.Enabled {
				item.NextRefresh = time.Time{}
			}
		}
		item.UsedByProjects = append([]string(nil), usage[rawURL]...)
		globalItems = append(globalItems, item)
	}
	sharedLock.RUnlock()
	traffic, trafficErr := s.trafficUsage()
	upstreamSummary := s.upstreamSummaries()
	for _, list := range [][]SubscriptionInfo{items, globalItems} {
		for i := range list {
			list[i].UpstreamSummary = upstreamSummary(config.NodeConfig{SubscriptionURL: list[i].URL}, true)
			list[i].Usage = nil
			if trafficErr == nil {
				value := traffic.Subscriptions[strings.TrimSpace(list[i].URL)]
				list[i].Usage = &value
			}
		}
	}
	payload := map[string]any{
		"items":         items,
		"global_items":  globalItems,
		"subscriptions": urls,
		"last_refresh":  status.LastRefresh,
		"next_refresh":  status.NextRefresh,
		"node_count":    status.NodeCount,
		"is_refreshing": status.IsRefreshing,
		"refresh_error": status.LastError,
		"sync_error":    status.LastSyncError,
		"refresh_count": status.RefreshCount,
		// Result of the latest refresh pass, split by how each subscription was
		// obtained: direct, through a proxy fallback, or failed.
		"last_fetch_direct": status.LastFetchDirect,
		"last_fetch_proxy":  status.LastFetchProxy,
		"last_fetch_failed": status.LastFetchFailed,
	}
	if trafficErr != nil {
		payload["usage_error"] = trafficErr.Error()
	}
	return payload
}

// handleSubscriptions provides CRUD for individual URLs while preserving the
// existing []string YAML representation.
func (s *Server) handleSubscriptions(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, s.subscriptionManagementPayload())
		return
	case http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch:
		if !s.ensureSharedSourceOwner(w) {
			return
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "subscription.mutate",
			Scope:     "workspace",
			Exclusive: true,
			Message:   "正在保存订阅配置",
		}, (*Server).handleSubscriptions) {
			return
		}
		s.routingMu.Lock()
		defer s.routingMu.Unlock()
		urls, enabled, interval := s.subscriptionConfigSnapshot()
		var req subscriptionMutationRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		req.URL = strings.TrimSpace(req.URL)
		req.OriginalURL = strings.TrimSpace(req.OriginalURL)
		globalScope := strings.EqualFold(strings.TrimSpace(req.Scope), "global") || !s.hasProjectScope()
		if req.Upstream != nil {
			if r.Method != http.MethodPost && r.Method != http.MethodPut {
				w.WriteHeader(400)
				writeJSON(w, map[string]any{"error": "此操作不支持同时修改前置代理"})
				return
			}
			req.Upstream.Kind = "subscription"
			req.Upstream.SubscriptionURL = req.URL
			controller, err := s.upstreamController()
			if err == nil {
				err = s.prepareUpstreamMutation(req.Upstream)
			}
			if err == nil {
				err = controller.ValidateUpstreamMutation(r.Context(), *req.Upstream)
			}
			if err != nil {
				w.WriteHeader(400)
				writeJSON(w, map[string]any{"error": err.Error()})
				return
			}
			// A newly added subscription must be available in all its upstream scopes.
			if r.Method == http.MethodPost && req.Projects != nil {
				selected := append([]string(nil), req.Upstream.ProjectIDs...)
				selected = append(selected, (*req.Projects)...)
				req.Projects = &selected
			}
		}
		var schedule *config.SubscriptionUpdateConfig
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			if req.Priority != nil && globalScope && r.Method == http.MethodPut && !s.hasProjectScope() {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": "全局订阅编辑不允许设置优先级，请在项目中编辑"})
				return
			}
			sharedLock := s.sharedSourceLock()
			sharedLock.RLock()
			current := config.SubscriptionUpdateConfig{Interval: config.DefaultSubscriptionUpdateInterval}
			lookupURL := req.OriginalURL
			if lookupURL == "" {
				lookupURL = req.URL
			}
			if shared := s.sharedSourceConfig(); shared != nil {
				current = shared.SubscriptionUpdate(lookupURL)
			}
			current.Priority = 0
			sharedLock.RUnlock()
			if req.AutoUpdate != nil {
				current.Enabled = *req.AutoUpdate
			}
			if req.RefreshInterval != nil {
				parsed, err := time.ParseDuration(strings.TrimSpace(*req.RefreshInterval))
				if err != nil || parsed < 5*time.Minute {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": "更新间隔不能小于 5 分钟，例如 24h 或 30m"})
					return
				}
				current.Interval = parsed
			}
			if req.Priority != nil {
				if *req.Priority < 0 {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": "订阅优先级不能小于 0"})
					return
				}
			}
			schedule = &current
		}
		var addedURL string
		var referenceOldURL, referenceNewURL string
		var membership *subscriptionMembership

		switch r.Method {
		case http.MethodPost:
			if err := validateSubscriptionURL(req.URL); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": err.Error()})
				return
			}
			for _, existing := range urls {
				if existing == req.URL {
					w.WriteHeader(http.StatusConflict)
					writeJSON(w, map[string]any{"error": "订阅已存在"})
					return
				}
			}
			urls = append(urls, req.URL)
			if globalScope || req.Upstream != nil {
				// A nil Projects field keeps the previous behaviour: the
				// subscription only joins the catalog and projects that load
				// every subscription pick it up on their own.
				if req.Projects != nil {
					include, exclude, err := s.resolveSubscriptionProjectMembership(*req.Projects)
					if err != nil {
						w.WriteHeader(http.StatusBadRequest)
						writeJSON(w, map[string]any{"error": err.Error()})
						return
					}
					membership = &subscriptionMembership{url: req.URL, include: include, exclude: exclude}
				} else if req.Upstream != nil {
					membership = &subscriptionMembership{url: req.URL, include: req.Upstream.ProjectIDs}
				}
			} else if err := s.setCurrentProjectSubscriptionIncluded(req.URL, true, urls); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				writeJSON(w, map[string]any{"error": err.Error()})
				return
			}
			addedURL = req.URL
		case http.MethodPut:
			if req.OriginalURL == "" {
				req.OriginalURL = req.URL
			}
			if err := validateSubscriptionURL(req.URL); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": err.Error()})
				return
			}
			found := false
			for i, existing := range urls {
				if existing == req.OriginalURL {
					urls[i] = req.URL
					found = true
				} else if existing == req.URL {
					w.WriteHeader(http.StatusConflict)
					writeJSON(w, map[string]any{"error": "订阅已存在"})
					return
				}
			}
			if !found {
				w.WriteHeader(http.StatusNotFound)
				writeJSON(w, map[string]any{"error": "订阅不存在"})
				return
			}
			if req.OriginalURL != req.URL {
				referenceOldURL = req.OriginalURL
				referenceNewURL = req.URL
			}
			if globalScope && req.Projects != nil {
				include, exclude, err := s.resolveSubscriptionProjectMembership(*req.Projects)
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": err.Error()})
					return
				}
				// Editing a subscription also edits its optional project bindings.
				// Treat the submitted project list as authoritative, just like POST.
				membership = &subscriptionMembership{url: req.URL, include: include, exclude: exclude}
			}
		case http.MethodDelete:
			target := req.URL
			deleteGlobal := globalScope
			if s.hasProjectScope() && req.DeleteGlobal != nil {
				deleteGlobal = *req.DeleteGlobal
			}
			if req.SkipUnchanged {
				currentURLs := urls
				if !deleteGlobal {
					currentURLs = s.effectiveSubscriptionURLs(urls)
				}
				if !subscriptionURLExists(currentURLs, target) {
					writeJSON(w, map[string]any{"skipped": true, "message": "订阅已删除或已移出"})
					return
				}
			}
			if !deleteGlobal {
				found := false
				for _, existing := range urls {
					if existing == target {
						found = true
						break
					}
				}
				if !found {
					w.WriteHeader(http.StatusNotFound)
					writeJSON(w, map[string]any{"error": "订阅不存在"})
					return
				}
				if err := s.setCurrentProjectSubscriptionIncluded(target, false, urls); err != nil {
					w.WriteHeader(http.StatusInternalServerError)
					writeJSON(w, map[string]any{"error": err.Error()})
					return
				}
				if err := s.reloadCurrentProjectSources(r.Context()); err != nil {
					writeJSON(w, map[string]any{"message": "已从当前项目移除订阅，但项目重载失败", "reload_error": err.Error(), "scope": "project"})
					return
				}
				writeJSON(w, map[string]any{"message": "订阅已从当前项目移除，全局订阅仍保留", "scope": "project"})
				return
			}
			filtered := make([]string, 0, len(urls))
			found := false
			for _, existing := range urls {
				if existing == target {
					found = true
					continue
				}
				filtered = append(filtered, existing)
			}
			if !found {
				w.WriteHeader(http.StatusNotFound)
				writeJSON(w, map[string]any{"error": "订阅不存在"})
				return
			}
			urls = filtered
			referenceOldURL = target
		case http.MethodPatch:
			if req.Projects != nil {
				s.applySubscriptionToProjects(w, r, req, urls)
				return
			}
			if req.URL == "" || req.Enabled == nil {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": "缺少订阅地址或启用状态"})
				return
			}
			if req.SkipUnchanged {
				currentURLs := urls
				if !globalScope {
					currentURLs = s.effectiveSubscriptionURLs(urls)
				}
				if !subscriptionURLExists(currentURLs, req.URL) {
					w.WriteHeader(http.StatusNotFound)
					writeJSON(w, map[string]any{"error": "订阅不存在或已移出当前项目"})
					return
				}
				if s.subscriptionEnabledInScope(req.URL, globalScope) == *req.Enabled {
					writeJSON(w, map[string]any{"skipped": true, "message": "订阅已处于目标状态"})
					return
				}
			}
			if *req.Enabled {
				if err := s.validateSubscriptionEnable(req.URL, globalScope); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": err.Error()})
					return
				}
			}
			if !globalScope {
				// A project-scoped toggle belongs to this project alone. It must
				// not touch the shared catalog, or a sibling project would be
				// affected by a decision that was never about it.
				if err := s.patchProjectSubscriptionEnabled(req.URL, *req.Enabled); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": err.Error()})
					return
				}
				writeJSON(w, s.savedSubscriptionPayload())
				return
			}
			if s.subRefresher == nil && s.projects == nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				writeJSON(w, map[string]any{"error": "订阅管理器未启用"})
				return
			}
			// Only a runtime that owns a node pool can validate this toggle
			// against its local cache. In single-project compatibility mode there
			// is no registry, so the refresher is the only owner and has to apply
			// the pause to its live box.
			//
			// The shared catalog is deliberately excluded: it owns the metadata
			// and the close state, but never the nodes, so its manager has no
			// local cache and would reject a re-open with "订阅没有本地节点缓存".
			// The shared config written below is the owner for this scope, and
			// reloadSharedSources propagates it to every project.
			if !s.catalogOnly && s.projects == nil {
				if err := s.subRefresher.SetSubscriptionEnabled(req.URL, *req.Enabled); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(w, map[string]any{"error": err.Error()})
					return
				}
			}
			sharedLock := s.sharedSourceLock()
			sharedLock.Lock()
			if shared := s.sharedSourceConfig(); shared != nil {
				// This is an explicit manual close; automatic refreshes cannot lift it.
				shared.SetSubscriptionEnabled(req.URL, *req.Enabled)
				if err := shared.SaveSettings(); err != nil {
					sharedLock.Unlock()
					w.WriteHeader(http.StatusInternalServerError)
					writeJSON(w, map[string]any{"error": fmt.Sprintf("保存订阅状态失败: %v", err)})
					return
				}
			}
			sharedLock.Unlock()
			// Reload before building the payload: the catalog manager only
			// learns about the new gate from this reload, so a payload taken
			// earlier would keep reporting the previous close.
			reloadStatus := make(map[string]any, 2)
			if s.projects != nil {
				// Every running project restarts so it inherits the new gate and
				// its node pool stops carrying the closed subscription's nodes.
				s.reloadSharedSources(r.Context(), reloadStatus)
			}
			payload := s.savedSubscriptionPayload()
			for key, value := range reloadStatus {
				payload[key] = value
			}
			writeJSON(w, payload)
			return
		}

		var reloadErr *subscriptionReloadError
		err := s.applySubscriptionConfig(urls, interval, referenceOldURL, referenceNewURL, membership, req.Upstream, req.URL, schedule)
		if err != nil && (addedURL == "" || !errors.As(err, &reloadErr)) {
			w.WriteHeader(http.StatusInternalServerError)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		var priorityErr error
		if req.Priority != nil && s.projects != nil {
			priorityProjects := []string(nil)
			if req.Projects != nil {
				priorityProjects = append(priorityProjects, (*req.Projects)...)
			}
			if len(priorityProjects) == 0 && s.hasProjectScope() {
				priorityProjects = []string{s.projectID}
			}
			priorityErr = s.projects.ApplySharedSubscriptionPriority(req.URL, *req.Priority, priorityProjects)
		}
		result, refreshErr := s.refreshAfterSubscriptionSave(urls, enabled, interval, addedURL)
		if addedURL != "" && s.hasProjectScope() {
			// The project that received this request was restarted when its definitions changed.
			if binding, err := s.projects.Project(s.projectID); err == nil {
				s.cfgSrc, s.mgr, s.subRefresher = binding.Config, binding.Monitor, binding.SubscriptionRefresher
			}
		}
		payload := s.savedSubscriptionPayload()
		if addedURL != "" {
			payload["initial_node_count"] = result.NodeCount
		}
		if refreshErr != nil {
			payload["message"] = "订阅配置已保存，但刷新失败"
			payload["refresh_error"] = refreshErr.Error()
		}
		if reloadErr != nil {
			payload["shared_reload_error"] = reloadErr.Error()
		}
		if result.SyncError != "" {
			payload["sync_error"] = result.SyncError
		}
		if priorityErr != nil {
			payload["priority_warning"] = priorityErr.Error()
		}
		writeJSON(w, payload)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// In a workspace, only a newly added URL needs a fetch. The catalog publishes it to the projects.
func (s *Server) refreshAfterSubscriptionSave(urls []string, enabled bool, interval time.Duration, addedURL string) (SubscriptionRefreshResult, error) {
	var selected []string
	if addedURL != "" {
		selected = []string{addedURL}
	}
	if s.projects == nil {
		if s.subRefresher == nil {
			return SubscriptionRefreshResult{}, errors.New("订阅管理器未启用")
		}
		return s.subRefresher.UpdateConfigAndRefresh(urls, enabled, interval, selected)
	}
	if addedURL == "" {
		return SubscriptionRefreshResult{}, nil
	}
	catalog, err := s.projects.SharedCatalog()
	if err != nil {
		return SubscriptionRefreshResult{}, err
	}
	if catalog.SubscriptionRefresher == nil {
		return SubscriptionRefreshResult{}, errors.New("订阅管理器未启用")
	}
	return catalog.SubscriptionRefresher.RefreshSelected(selected)
}

// A configuration save has its own outcome, independent of the previous fetch.
func (s *Server) savedSubscriptionPayload() map[string]any {
	payload := s.subscriptionManagementPayload()
	delete(payload, "refresh_error")
	delete(payload, "sync_error")
	return payload
}

// The compatibility settings endpoint now requires a subscription URL.
func (s *Server) handleSubscriptionSettings(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		URL      string  `json:"url"`
		Enabled  *bool   `json:"enabled"`
		Interval *string `json:"interval"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.URL) == "" {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "请指定需要设置自动更新的订阅地址"})
		return
	}
	body, _ := json.Marshal(subscriptionMutationRequest{URL: req.URL, OriginalURL: req.URL, AutoUpdate: req.Enabled, RefreshInterval: req.Interval, Scope: "global"})
	clone := r.Clone(r.Context())
	clone.Body = io.NopCloser(bytes.NewReader(body))
	clone.ContentLength = int64(len(body))
	s.handleSubscriptions(w, clone)
}

func (s *Server) subscriptionRefreshMessage() string {
	switch {
	case s.catalogOnly:
		return "正在手动更新全局订阅"
	case s.hasProjectScope():
		return "正在手动更新当前项目的订阅"
	default:
		return "正在手动更新订阅"
	}
}

func (s *Server) handleManagedSubscriptionRefresh(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if s.subRefresher == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"error": "订阅管理器未启用"})
		return
	}
	if s.enqueueAsyncMutation(w, r, TaskSpec{Kind: "subscriptions.refresh", Message: s.subscriptionRefreshMessage()}, (*Server).handleManagedSubscriptionRefresh) {
		return
	}
	var req struct {
		URL  string    `json:"url"`
		URLs *[]string `json:"urls"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "请求格式错误"})
		return
	}
	urls, _, _ := s.subscriptionConfigSnapshot()
	effectiveURLs := s.effectiveSubscriptionURLs(urls)
	selected := effectiveURLs
	if req.URLs != nil {
		selected = *req.URLs
	} else if strings.TrimSpace(req.URL) != "" {
		selected = []string{req.URL}
	}
	if req.URLs != nil && len(selected) == 0 {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "请至少选择一个订阅"})
		return
	}
	known := make(map[string]bool, len(effectiveURLs))
	for _, rawURL := range effectiveURLs {
		known[rawURL] = true
	}
	seen := make(map[string]bool, len(selected))
	requested := make([]string, 0, len(selected))
	for _, rawURL := range selected {
		rawURL = strings.TrimSpace(rawURL)
		if !known[rawURL] {
			w.WriteHeader(http.StatusNotFound)
			writeJSON(w, map[string]any{"error": "所选订阅不存在或不属于当前项目"})
			return
		}
		if !seen[rawURL] {
			requested = append(requested, rawURL)
			seen[rawURL] = true
		}
	}
	result := SubscriptionRefreshResult{FailedURLs: []string{}}
	var refreshErr error
	if len(requested) > 0 {
		result, refreshErr = s.subRefresher.RefreshSelected(requested)
	}
	payload := s.subscriptionManagementPayload()
	payload["refresh_error"] = ""
	payload["sync_error"] = result.SyncError
	if refreshErr != nil {
		payload["refresh_error"] = refreshErr.Error()
	}
	payload["success_count"] = len(requested) - len(result.FailedURLs)
	payload["failed_count"] = len(result.FailedURLs)
	payload["failed_urls"] = result.FailedURLs
	writeJSON(w, payload)
}

// nodePayload is the JSON request body for node CRUD operations.
type nodePayload struct {
	Upstream        *UpstreamMutation `json:"upstream,omitempty"`
	Name            string            `json:"name"`
	URI             string            `json:"uri"`
	Priority        *int              `json:"priority,omitempty"`
	InheritPriority bool              `json:"inherit_priority,omitempty"`
	Port            uint16            `json:"port"`
	Username        string            `json:"username"`
	Password        string            `json:"password"`
	// ProjectIDs limits a newly created shared node to the selected projects.
	// The WebUI always sends it when adding manually; omitted preserves the
	// legacy behaviour (project scope joins the current project, global scope
	// leaves the node visible to every project).
	ProjectIDs []string `json:"project_ids,omitempty"`
}

type deleteNodesPayload struct {
	Names        []string `json:"names"`
	DeleteGlobal *bool    `json:"delete_global,omitempty"`
}

func (p nodePayload) toConfig() config.NodeConfig {
	node := config.NodeConfig{
		Name:     p.Name,
		URI:      p.URI,
		Port:     p.Port,
		Username: p.Username,
		Password: p.Password,
	}
	if p.Priority != nil {
		node.Priority = *p.Priority
	}
	return node
}

// configNodeView adds display-only ownership metadata without exposing the
// subscription URL or persisting it with the node definition.
type configNodeView struct {
	UpstreamSummary string `json:"upstream_summary,omitempty"`
	config.NodeConfig
	EffectivePriority int `json:"effective_priority"`
	// ID is the stable runtime identity used by project-level excluded_nodes.
	// NodeConfig intentionally keeps StateKey internal, so expose this
	// display-only value for the project editor instead of leaking runtime fields.
	ID               string `json:"id"`
	SubscriptionName string `json:"subscription_name,omitempty"`
	// Status is the latest probe-derived health state of this node, synced from
	// the runtime monitor. Empty ("") means the node has not been probed yet.
	// Possible values: "", "valid", "abnormal", "blacklisted", "quarantined".
	Status string `json:"status,omitempty"`
}

func (s *Server) nodeSchedulingPriority(node config.NodeConfig, globalScope bool) int {
	priority, _, _ := s.nodePriorityDetails(node, globalScope)
	return priority
}

func (s *Server) nodePriorityDetails(node config.NodeConfig, globalScope bool) (effective, inherited int, overrideSet bool) {
	if globalScope {
		lock := s.sharedSourceLock()
		if lock != nil {
			lock.RLock()
		}
		if cfg := s.sharedSourceConfig(); cfg != nil {
			effective = cfg.EffectiveNodePriority(node)
			inherited = cfg.InheritedNodePriority(node)
			_, overrideSet = cfg.NodePriorityOverride(node)
		}
		if lock != nil {
			lock.RUnlock()
		}
		return effective, inherited, overrideSet
	}

	if s.cfgMu != nil {
		s.cfgMu.RLock()
	}
	if cfg := s.cfgSrc; cfg != nil {
		effective = cfg.EffectiveNodePriority(node)
		inherited = cfg.InheritedNodePriority(node)
		_, overrideSet = cfg.NodePriorityOverride(node)
	}
	if s.cfgMu != nil {
		s.cfgMu.RUnlock()
	}
	return effective, inherited, overrideSet
}

func (s *Server) saveNodePriorityOverride(oldID, newID string, priority *int, inherit, globalScope bool) error {
	if globalScope {
		return errors.New("全局不能设置节点优先级，请在项目中编辑")
	}
	oldID = strings.TrimSpace(oldID)
	newID = strings.TrimSpace(newID)
	if oldID == "" {
		oldID = newID
	}
	if newID == "" {
		newID = oldID
	}
	if newID == "" {
		return errors.New("节点缺少稳定标识")
	}
	if !inherit && priority == nil {
		return errors.New("请指定节点优先级或选择继承")
	}
	if priority != nil && *priority < 0 {
		return errors.New("节点优先级不能小于 0")
	}

	if globalScope {
		lock := s.sharedSourceLock()
		if lock != nil {
			lock.Lock()
			defer lock.Unlock()
		}
		cfg := s.sharedSourceConfig()
		if cfg == nil {
			return errors.New("共享节点配置未初始化")
		}
		previous := config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides)
		cfg.NodePriorityOverrides = config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides)
		delete(cfg.NodePriorityOverrides, oldID)
		if inherit {
			delete(cfg.NodePriorityOverrides, newID)
		} else {
			cfg.NodePriorityOverrides[newID] = *priority
		}
		if err := cfg.SaveSettings(); err != nil {
			cfg.NodePriorityOverrides = previous
			return fmt.Errorf("保存全局节点优先级失败: %w", err)
		}
		return nil
	}

	if s.cfgMu != nil {
		s.cfgMu.Lock()
		defer s.cfgMu.Unlock()
	}
	cfg := s.cfgSrc
	if cfg == nil {
		return errors.New("项目配置未初始化")
	}
	previous := config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides)
	cfg.NodePriorityOverrides = config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides)
	delete(cfg.NodePriorityOverrides, oldID)
	if inherit {
		delete(cfg.NodePriorityOverrides, newID)
	} else {
		cfg.NodePriorityOverrides[newID] = *priority
	}
	if err := cfg.SaveSettings(); err != nil {
		cfg.NodePriorityOverrides = previous
		return fmt.Errorf("保存项目节点优先级失败: %w", err)
	}
	return nil
}

func (s *Server) rewriteGlobalNodePriorityOverrides(references map[string]string) error {
	lock := s.sharedSourceLock()
	if lock != nil {
		lock.Lock()
		defer lock.Unlock()
	}
	cfg := s.sharedSourceConfig()
	if cfg == nil {
		return nil
	}
	updated := config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides)
	changed := false
	for oldID, rawNewID := range references {
		priority, exists := updated[oldID]
		if !exists {
			continue
		}
		delete(updated, oldID)
		if newID := strings.TrimSpace(rawNewID); newID != "" {
			if _, alreadySet := updated[newID]; !alreadySet {
				updated[newID] = priority
			}
		}
		changed = true
	}
	if !changed {
		return nil
	}
	previous := cfg.NodePriorityOverrides
	cfg.NodePriorityOverrides = updated
	if err := cfg.SaveSettings(); err != nil {
		cfg.NodePriorityOverrides = previous
		return fmt.Errorf("保存全局节点优先级覆盖失败: %w", err)
	}
	return nil
}

// nodeStatus constants describe the probe-derived state shown on the node
// configuration page. The empty string is reserved for "not probed yet".
const (
	nodeStatusValid       = "valid"
	nodeStatusAbnormal    = "abnormal"
	nodeStatusBlacklisted = "blacklisted"
	// nodeStatusQuarantined is the manual "小黑屋" state. It takes priority over
	// the probe-derived states because it is an explicit operator decision and
	// it is the only state that cannot clear itself.
	nodeStatusQuarantined = "quarantined"
)

// classifyNodeStatus maps a runtime snapshot onto the compact status string used
// by the node configuration page. It reports whether the node has been probed.
func classifyNodeStatus(snap Snapshot) (status string, probed bool) {
	if snap.Quarantined {
		return nodeStatusQuarantined, true
	}
	if snap.Blacklisted {
		return nodeStatusBlacklisted, true
	}
	if !snap.InitialCheckDone {
		return "", false
	}
	if snap.Available {
		return nodeStatusValid, true
	}
	return nodeStatusAbnormal, true
}

// runtimeNodeStatusIndex returns the probe-derived status of every registered
// runtime node, keyed by stable node identity. Two keys are emitted per node —
// its state ID and its stable URI key — so config node definitions that come
// from a different normalization pass still match by URI. The empty string means
// "not probed".
func (s *Server) runtimeNodeStatusIndex() map[string]configNodeStatusEntry {
	index := make(map[string]configNodeStatusEntry)
	if s.mgr == nil {
		return index
	}
	for _, snap := range s.mgr.SnapshotFiltered(false) {
		status, probed := classifyNodeStatus(snap)
		if !probed {
			continue
		}
		statusEntry := configNodeStatusEntry{status: status, probed: true}
		if snap.ID != "" {
			index[snap.ID] = statusEntry
		}
		if key := config.StableNodeKey(snap.URI); key != "" {
			index[key] = statusEntry
		}
	}
	return index
}

type configNodeStatusEntry struct {
	status string
	probed bool
}

// configNodeStatusFor resolves the display status for a config node definition.
func (s *Server) configNodeStatusFor(node config.NodeConfig, index map[string]configNodeStatusEntry) string {
	if entry, ok := index[node.StateID()]; ok {
		return entry.status
	}
	if entry, ok := index[config.StableNodeKey(node.URI)]; ok {
		return entry.status
	}
	return ""
}

type snapshotNodeView struct {
	Snapshot
	Usage            *state.TrafficUsage `json:"usage"`
	SubscriptionName string              `json:"subscription_name,omitempty"`
	// Source is re-exposed here because NodeInfo hides it from JSON with
	// `json:"-"`. The dashboard node list needs it to filter nodes by origin
	// (subscription / nodes_file / inline), and a field declared on this struct
	// shadows the embedded one during marshalling.
	Source string `json:"source,omitempty"`
}

func (s *Server) subscriptionDisplayNames() map[string]string {
	subscriptionNames := make(map[string]string)
	if s.subRefresher != nil {
		for _, subscription := range s.subRefresher.Subscriptions() {
			rawURL := strings.TrimSpace(subscription.URL)
			if rawURL != "" {
				subscriptionNames[rawURL] = strings.TrimSpace(subscription.Name)
			}
		}
	}
	return subscriptionNames
}

func (s *Server) snapshotNodeViews(nodes []Snapshot) []snapshotNodeView {
	subscriptionNames := s.subscriptionDisplayNames()
	views := make([]snapshotNodeView, 0, len(nodes))
	for _, node := range nodes {
		view := snapshotNodeView{Snapshot: node, Source: node.Source}
		if node.Source == string(config.NodeSourceSubscription) {
			view.SubscriptionName = subscriptionNames[strings.TrimSpace(node.SubscriptionURL)]
			if view.SubscriptionName == "" {
				view.SubscriptionName = subscriptionNameFromURL(node.SubscriptionURL)
			}
		}
		views = append(views, view)
	}
	return views
}

func (s *Server) configNodeViews(nodes []config.NodeConfig, globalScope bool) []configNodeView {
	subscriptionNames := s.subscriptionDisplayNames()
	statusIndex := s.runtimeNodeStatusIndex()
	upstreamSummary := s.upstreamSummaries()

	views := make([]configNodeView, 0, len(nodes))
	for _, node := range nodes {
		view := configNodeView{
			NodeConfig: node, ID: node.StateID(), UpstreamSummary: upstreamSummary(node, false),
			EffectivePriority: s.nodeSchedulingPriority(node, globalScope),
		}
		if node.Source == config.NodeSourceSubscription {
			view.SubscriptionName = subscriptionNames[strings.TrimSpace(node.SubscriptionURL)]
			if view.SubscriptionName == "" {
				view.SubscriptionName = subscriptionNameFromURL(node.SubscriptionURL)
			}
		}
		view.Status = s.configNodeStatusFor(node, statusIndex)
		views = append(views, view)
	}
	return views
}

func subscriptionNameFromURL(rawURL string) string {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err == nil && parsed.Hostname() != "" {
		return parsed.Hostname()
	}
	return "未知订阅"
}

// nodeProjectMembership translates the selected project IDs into the include
// and exclude lists understood by ApplySharedNodeMembership. When
// requireSelection is true (global view), at least one existing project must be
// selected; when there are no projects at all the node simply stays global.
func (s *Server) nodeProjectMembership(selected []string, requireSelection bool) (include, exclude []string, err error) {
	if s.projects == nil {
		return nil, nil, nil
	}
	projects := s.projects.ListProjects()
	if len(projects) == 0 {
		if len(selected) > 0 {
			return nil, nil, errors.New("项目不存在")
		}
		return nil, nil, nil
	}
	known := make(map[string]bool, len(projects))
	for _, project := range projects {
		known[project.ID] = true
	}
	desired := make(map[string]bool, len(selected))
	for _, rawID := range selected {
		id := strings.TrimSpace(rawID)
		if id == "" {
			continue
		}
		if !known[id] {
			return nil, nil, fmt.Errorf("项目不存在: %s", id)
		}
		desired[id] = true
	}
	if requireSelection && len(desired) == 0 {
		return nil, nil, errors.New("请至少选择一个项目")
	}
	for id := range known {
		if desired[id] {
			include = append(include, id)
		} else {
			exclude = append(exclude, id)
		}
	}
	sort.Strings(include)
	sort.Strings(exclude)
	return include, exclude, nil
}

// findConfigNodeByName resolves one node from the active scope's effective
// node list. It returns ErrNodeNotFound when the name is unknown.
func (s *Server) findConfigNodeByName(ctx context.Context, name string) (*config.NodeConfig, error) {
	nodes, err := s.nodeMgr.ListConfigNodes(ctx)
	if err != nil {
		return nil, err
	}
	for index := range nodes {
		if nodes[index].Name == name {
			return &nodes[index], nil
		}
	}
	return nil, ErrNodeNotFound
}

// isSharedConfigNode reports whether the node lives in the shared catalog.
// Project-local nodes have no project availability scope because other
// projects never inherit them.
func (s *Server) isSharedConfigNode(node config.NodeConfig) bool {
	cfg := s.sharedSourceConfig()
	if cfg == nil {
		return false
	}
	lock := s.sharedSourceLock()
	lock.RLock()
	defer lock.RUnlock()
	for _, shared := range cfg.Nodes {
		if shared.StateID() == node.StateID() {
			return true
		}
	}
	return false
}

// handleConfigNodes handles listing, creation, and batch deletion of config nodes.
func (s *Server) handleConfigNodes(w http.ResponseWriter, r *http.Request) {
	if !s.ensureNodeManager(w) {
		return
	}
	globalScope := !s.hasProjectScope() || strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("scope")), "global")

	switch r.Method {
	case http.MethodGet:
		if globalScope && s.sharedCfg != nil {
			sharedLock := s.sharedSourceLock()
			sharedLock.RLock()
			nodes := append([]config.NodeConfig(nil), s.sharedCfg.Nodes...)
			sharedLock.RUnlock()
			writeJSON(w, map[string]any{"nodes": s.configNodeViews(nodes, true)})
			return
		}
		nodes, err := s.nodeMgr.ListConfigNodes(r.Context())
		if err != nil {
			s.respondNodeError(w, err)
			return
		}
		writeJSON(w, map[string]any{"nodes": s.configNodeViews(nodes, false)})
	case http.MethodPost:
		if !s.ensureSharedSourceOwner(w) {
			return
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "node.create",
			Scope:     map[bool]string{true: "global", false: "project"}[globalScope],
			Resource:  map[bool]string{true: "", false: "project:" + s.projectID}[globalScope],
			Exclusive: true,
			Message:   "正在添加节点",
		}, (*Server).handleConfigNodes) {
			return
		}
		var payload nodePayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		var nodeInclude, nodeExclude []string
		if len(payload.ProjectIDs) > 0 || globalScope {
			var membershipErr error
			nodeInclude, nodeExclude, membershipErr = s.nodeProjectMembership(payload.ProjectIDs, globalScope)
			if membershipErr != nil {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": membershipErr.Error()})
				return
			}
		}
		s.routingMu.Lock()
		defer s.routingMu.Unlock()
		draft := payload.toConfig()
		requestedPriority := payload.Priority
		draft.Priority = 0
		if payload.Upstream != nil && s.isSharedConfigNode(draft) {
			s.respondNodeError(w, fmt.Errorf("%w: 此节点地址已存在，请编辑已有节点的前置代理", ErrNodeConflict))
			return
		}
		node, err := s.nodeMgr.CreateNode(r.Context(), draft)
		if err != nil {
			s.respondNodeError(w, err)
			return
		}
		priorityProjects := append([]string(nil), payload.ProjectIDs...)
		if len(priorityProjects) == 0 && s.hasProjectScope() {
			priorityProjects = []string{s.projectID}
		}
		if requestedPriority != nil && *requestedPriority > 0 && s.projects != nil {
			if err := s.projects.ApplySharedNodePriorities([]string{node.StateID()}, *requestedPriority, false, priorityProjects); err != nil {
				s.respondNodeError(w, err)
				return
			}
		}
		if err := s.configureAddedNodes(r.Context(), []config.NodeConfig{node}, nodeInclude, nodeExclude, payload.Upstream); err != nil {
			s.respondNodeError(w, err)
			return
		}
		response := map[string]any{"node": node}
		s.reloadAfterNodeChange(r.Context(), response, "节点已添加并重载生效")
		writeJSON(w, response)
	case http.MethodDelete:
		if !s.ensureSharedSourceOwner(w) {
			return
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "node.delete",
			Scope:     map[bool]string{true: "global", false: "project"}[globalScope],
			Resource:  map[bool]string{true: "", false: "project:" + s.projectID}[globalScope],
			Exclusive: true,
			Message:   "正在删除节点",
		}, (*Server).handleConfigNodes) {
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
		var payload deleteNodesPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		names := make([]string, 0, len(payload.Names))
		seen := make(map[string]struct{}, len(payload.Names))
		for _, rawName := range payload.Names {
			name := strings.TrimSpace(rawName)
			if name == "" {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": "节点名称不能为空"})
				return
			}
			if _, exists := seen[name]; exists {
				continue
			}
			seen[name] = struct{}{}
			names = append(names, name)
		}
		if len(names) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请选择要删除的节点"})
			return
		}

		deleteGlobal := !s.hasProjectScope()
		if s.hasProjectScope() && payload.DeleteGlobal != nil {
			deleteGlobal = *payload.DeleteGlobal
		}
		if !deleteGlobal {
			nodes, err := s.nodeMgr.ListConfigNodes(r.Context())
			if err != nil {
				s.respondNodeError(w, err)
				return
			}
			byName := make(map[string]config.NodeConfig, len(nodes))
			for _, node := range nodes {
				byName[node.Name] = node
			}
			targets := make([]config.NodeConfig, 0, len(names))
			for _, name := range names {
				node, exists := byName[name]
				if !exists {
					s.respondNodeError(w, fmt.Errorf("%w: %s", ErrNodeNotFound, name))
					return
				}
				targets = append(targets, node)
			}
			if err := s.setCurrentProjectNodesIncluded(targets, false); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				writeJSON(w, map[string]any{"error": err.Error()})
				return
			}
			response := map[string]any{"scope": "project", "deleted_count": len(targets)}
			if err := s.reloadCurrentProjectSources(r.Context()); err != nil {
				response["message"] = fmt.Sprintf("已从当前项目移除 %d 个节点，但项目重载失败", len(targets))
				response["reload_error"] = err.Error()
			} else {
				response["message"] = fmt.Sprintf("已从当前项目移除 %d 个节点，全局节点仍保留", len(targets))
			}
			writeJSON(w, response)
			return
		}

		nodes, err := s.nodeMgr.ListConfigNodes(r.Context())
		if err != nil {
			s.respondNodeError(w, err)
			return
		}
		var oldIDs []string
		for _, node := range nodes {
			if _, deleting := seen[node.Name]; deleting {
				oldIDs = append(oldIDs, node.StateID())
			}
		}
		var deleted int
		err = s.changeNodeWithUpstreams(r.Context(), oldIDs, nil, nil, func() error {
			var err error
			deleted, err = s.nodeMgr.DeleteNodes(r.Context(), names)
			return err
		})
		if err != nil {
			s.respondNodeError(w, err)
			return
		}
		response := map[string]any{"scope": "global", "deleted_count": deleted}
		globalReferences := make(map[string]string, len(oldIDs))
		for _, nodeID := range oldIDs {
			globalReferences[nodeID] = ""
		}
		if priorityErr := s.rewriteGlobalNodePriorityOverrides(globalReferences); priorityErr != nil {
			response["priority_warning"] = priorityErr.Error()
		}
		if s.projects != nil {
			if priorityErr := s.projects.PruneSharedNodePriorityOverrides(oldIDs); priorityErr != nil {
				response["project_priority_warning"] = priorityErr.Error()
			}
		}
		s.reloadAfterNodeChange(r.Context(), response, fmt.Sprintf("已删除 %d 个节点并重载生效", deleted))
		writeJSON(w, response)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// handleConfigNodeItem handles PUT (update) and DELETE for a specific config node.
func (s *Server) handleConfigNodeItem(w http.ResponseWriter, r *http.Request) {
	if !s.ensureNodeManager(w) {
		return
	}

	namePart := strings.TrimPrefix(r.URL.Path, "/api/nodes/config/")
	nodeName, err := url.PathUnescape(namePart)
	if err != nil || nodeName == "" {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "节点名称无效"})
		return
	}

	switch r.Method {
	case http.MethodGet:
		target, err := s.findConfigNodeByName(r.Context(), nodeName)
		if err != nil {
			s.respondNodeError(w, err)
			return
		}
		globalScope := !s.hasProjectScope() || strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("scope")), "global")
		effectivePriority, inheritedPriority, nodeOverrideSet := s.nodePriorityDetails(*target, globalScope)
		shared := s.projects != nil && s.isSharedConfigNode(*target)
		projectIDs := []string{}
		if shared && s.projects != nil {
			projectIDs, err = s.projects.NodeProjectIDs(target.StateID())
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				writeJSON(w, map[string]any{"error": err.Error()})
				return
			}
		}
		inherited := map[string]config.UpstreamProxy{}
		if controller, ok := s.projects.(UpstreamController); ok && target.SubscriptionURL != "" {
			policies, err := controller.UpstreamConfigurations()
			if err != nil {
				s.respondNodeError(w, err)
				return
			}
			for id, policy := range policies {
				if front, found := policy.Subscriptions[target.SubscriptionURL]; found {
					inherited[id] = front
				}
			}
		}
		writeJSON(w, map[string]any{
			"subscription_upstreams":     inherited,
			"node":                       target,
			"effective_priority":         effectivePriority,
			"inherited_priority":         inheritedPriority,
			"node_priority_override_set": nodeOverrideSet,
			"project_ids":                projectIDs,
			"shared":                     shared,
		})
	case http.MethodPut:
		if !s.ensureSharedSourceOwner(w) {
			return
		}
		globalScope := !s.hasProjectScope() || strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("scope")), "global")
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "node.update",
			Scope:     map[bool]string{true: "global", false: "project"}[globalScope],
			Resource:  map[bool]string{true: "", false: "project:" + s.projectID}[globalScope],
			Exclusive: true,
			Message:   "正在更新节点",
		}, (*Server).handleConfigNodeItem) {
			return
		}
		var payload nodePayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		if payload.Priority != nil && *payload.Priority < 0 {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "节点优先级不能小于 0"})
			return
		}
		// Scope is optional on update for backward compatibility; the WebUI
		// always sends it for shared nodes.
		applyMembership := len(payload.ProjectIDs) > 0 && s.projects != nil
		var nodeInclude, nodeExclude []string
		if applyMembership {
			var membershipErr error
			nodeInclude, nodeExclude, membershipErr = s.nodeProjectMembership(payload.ProjectIDs, false)
			if membershipErr != nil {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": membershipErr.Error()})
				return
			}
		}
		previous, _ := s.findConfigNodeByName(r.Context(), nodeName)
		// Membership has to be decided before the update: a URI change replaces
		// the node's stable identity in the shared catalog.
		previousShared := previous != nil && s.isSharedConfigNode(*previous)
		draft := payload.toConfig()
		priorityOverrideEdit := !globalScope && previous != nil && (payload.Priority != nil || payload.InheritPriority) &&
			(previous.Source == config.NodeSourceSubscription || (previousShared && !globalScope))
		var oldIDs []string
		if previous != nil {
			draft.Source, draft.SubscriptionURL = previous.Source, previous.SubscriptionURL
			if globalScope {
				draft.Priority = 0
			}
			if priorityOverrideEdit || payload.Priority == nil {
				draft.Priority = previous.Priority
			}
			if previous.NodeKey() == draft.NodeKey() {
				draft.StateKey = previous.StateKey
			}
		}
		if previous != nil && (previous.StateID() != draft.StateID() || payload.Upstream != nil) {
			oldIDs = []string{previous.StateID()}
		}
		var node config.NodeConfig
		if payload.Upstream != nil {
			if previous == nil {
				s.respondNodeError(w, ErrNodeNotFound)
				return
			}
			payload.Upstream.Kind = "node"
			payload.Upstream.NodeIDs = oldIDs
		}
		priorityOnlyEdit := priorityOverrideEdit && previous.Name == draft.Name && previous.URI == draft.URI && payload.Upstream == nil
		err = s.changeNodeWithUpstreams(r.Context(), oldIDs, &draft, payload.Upstream, func() error {
			if priorityOnlyEdit {
				node = *previous
				return nil
			}
			if previous != nil && previous.Name == draft.Name && previous.URI == draft.URI && payload.Upstream != nil && !previousShared {
				node = *previous
				return nil
			}
			var err error
			node, err = s.nodeMgr.UpdateNode(r.Context(), nodeName, draft)
			return err
		})
		if err != nil {
			s.respondNodeError(w, err)
			return
		}
		response := map[string]any{"node": node}
		if priorityOverrideEdit {
			priorityProjects := append([]string(nil), payload.ProjectIDs...)
			if len(priorityProjects) == 0 && s.hasProjectScope() {
				priorityProjects = []string{s.projectID}
			}
			priority := 0
			if payload.Priority != nil {
				priority = *payload.Priority
			}
			var priorityErr error
			if s.projects != nil && len(priorityProjects) > 0 {
				priorityErr = s.projects.ApplySharedNodePriorities([]string{node.StateID()}, priority, payload.InheritPriority, priorityProjects)
			} else {
				priorityErr = s.saveNodePriorityOverride(previous.StateID(), node.StateID(), payload.Priority, payload.InheritPriority, globalScope)
			}
			if priorityErr != nil {
				response["priority_warning"] = priorityErr.Error()
			}
		}
		if applyMembership && (previous == nil || previousShared) {
			if err := s.projects.ApplySharedNodeMembership(node.StateID(), nodeInclude, nodeExclude); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				writeJSON(w, map[string]any{
					"error": "节点已更新，但项目可用范围保存失败: " + err.Error(),
					"node":  node,
				})
				return
			}
		}
		// A URI change derives a new stable identity. Migrate priority overrides
		// and drop old exclusions so neither setting becomes stale.
		if previousShared && previous != nil && previous.StateID() != node.StateID() {
			if priorityErr := s.rewriteGlobalNodePriorityOverrides(map[string]string{previous.StateID(): node.StateID()}); priorityErr != nil {
				response["priority_warning"] = priorityErr.Error()
			}
			if priorityErr := s.projects.RewriteSharedNodePriorityReferences(previous.StateID(), node.StateID()); priorityErr != nil {
				response["project_priority_warning"] = priorityErr.Error()
			}
			if err := s.projects.PruneSharedNodeMemberships([]string{previous.StateID()}); err != nil {
				s.logger.Printf("清理旧节点关联失败 node=%s: %v", previous.Name, err)
				response["scope_warning"] = "旧节点关联清理失败: " + err.Error()
			}
		}
		s.reloadAfterNodeChange(r.Context(), response, "节点已更新并重载生效")
		writeJSON(w, response)
	case http.MethodDelete:
		if !s.ensureSharedSourceOwner(w) {
			return
		}
		globalScope := !s.hasProjectScope()
		if s.hasProjectScope() {
			if raw := strings.TrimSpace(r.URL.Query().Get("delete_global")); raw != "" {
				if parsed, parseErr := strconv.ParseBool(raw); parseErr == nil {
					globalScope = parsed
				}
			}
		}
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "node.delete",
			Scope:     map[bool]string{true: "global", false: "project"}[globalScope],
			Resource:  map[bool]string{true: "", false: "project:" + s.projectID}[globalScope],
			Exclusive: true,
			Message:   "正在删除节点",
		}, (*Server).handleConfigNodeItem) {
			return
		}
		deleteGlobal := !s.hasProjectScope()
		if raw := strings.TrimSpace(r.URL.Query().Get("delete_global")); s.hasProjectScope() && raw != "" {
			deleteGlobal, err = strconv.ParseBool(raw)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": "delete_global 必须是 true 或 false"})
				return
			}
		}
		if !deleteGlobal {
			nodes, listErr := s.nodeMgr.ListConfigNodes(r.Context())
			if listErr != nil {
				s.respondNodeError(w, listErr)
				return
			}
			var target *config.NodeConfig
			for index := range nodes {
				if nodes[index].Name == nodeName {
					target = &nodes[index]
					break
				}
			}
			if target == nil {
				s.respondNodeError(w, ErrNodeNotFound)
				return
			}
			if err := s.setCurrentProjectNodeIncluded(*target, false); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				writeJSON(w, map[string]any{"error": err.Error()})
				return
			}
			response := map[string]any{"scope": "project"}
			if err := s.reloadCurrentProjectSources(r.Context()); err != nil {
				response["message"] = "已从当前项目移除节点，但项目重载失败"
				response["reload_error"] = err.Error()
			} else {
				response["message"] = "节点已从当前项目移除，全局节点仍保留"
			}
			writeJSON(w, response)
			return
		}
		var oldIDs []string
		if previous, _ := s.findConfigNodeByName(r.Context(), nodeName); previous != nil {
			oldIDs = []string{previous.StateID()}
		}
		if err := s.changeNodeWithUpstreams(r.Context(), oldIDs, nil, nil, func() error { return s.nodeMgr.DeleteNode(r.Context(), nodeName) }); err != nil {
			s.respondNodeError(w, err)
			return
		}
		response := map[string]any{}
		if len(oldIDs) > 0 {
			if priorityErr := s.rewriteGlobalNodePriorityOverrides(map[string]string{oldIDs[0]: ""}); priorityErr != nil {
				response["priority_warning"] = priorityErr.Error()
			}
		}
		if len(oldIDs) > 0 && s.projects != nil {
			if priorityErr := s.projects.RewriteSharedNodePriorityReferences(oldIDs[0], ""); priorityErr != nil {
				response["project_priority_warning"] = priorityErr.Error()
			}
		}
		s.reloadAfterNodeChange(r.Context(), response, "节点已删除并重载生效")
		writeJSON(w, response)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// ReportNodeImportProgress counts parsed entries, including skipped ones.
// Reserve the last part of the task for persistence, routing and reload.
func ReportNodeImportProgress(ctx context.Context, processed, total, skipped int) {
	reporter := taskReporterFromContext(ctx)
	if reporter == nil || total == 0 {
		return
	}
	message := "正在检查并添加节点"
	if processed == total {
		message = "正在保存节点配置"
		if skipped == total {
			message = "没有需要新增的节点"
		}
	}
	reporter.Update(10+65*float64(processed)/float64(total), message, map[string]int{
		"processed": processed, "total": total, "skipped": skipped,
	})
}

// handleNodeImport parses YAML/TXT/pasted content and atomically adds nodes.
func (s *Server) handleNodeImport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if !s.ensureNodeManager(w) {
		return
	}
	if !s.ensureSharedSourceOwner(w) {
		return
	}
	globalScope := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("scope")), "global")
	if s.enqueueAsyncMutation(w, r, TaskSpec{
		Kind:      "node.import",
		Scope:     map[bool]string{true: "global", false: "project"}[globalScope],
		Resource:  map[bool]string{true: "", false: "project:" + s.projectID}[globalScope],
		Exclusive: true,
		Message:   "正在导入节点",
	}, (*Server).handleNodeImport) {
		return
	}

	const (
		maxImportContentSize = 10 * 1024 * 1024
		maxImportBodySize    = 24 * 1024 * 1024
	)
	r.Body = http.MaxBytesReader(w, r.Body, maxImportBodySize)
	var req struct {
		Content     string            `json:"content"`
		Filename    string            `json:"filename,omitempty"`
		SummaryOnly bool              `json:"summary_only,omitempty"`
		Priority    *int              `json:"priority,omitempty"`
		ProjectIDs  []string          `json:"project_ids,omitempty"`
		Upstream    *UpstreamMutation `json:"upstream,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "导入内容格式错误或文件过大"})
		return
	}
	if len(req.Content) > maxImportContentSize {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		writeJSON(w, map[string]any{"error": "导入文件不能超过 10 MB"})
		return
	}

	// The WebUI always sends project_ids when projects exist; global scope keeps
	// the hard requirement of at least one project.
	var nodeInclude, nodeExclude []string
	if len(req.ProjectIDs) > 0 || globalScope {
		var membershipErr error
		nodeInclude, nodeExclude, membershipErr = s.nodeProjectMembership(req.ProjectIDs, globalScope)
		if membershipErr != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": membershipErr.Error()})
			return
		}
	}

	reporter := taskReporterFromContext(r.Context())
	reporter.Update(5, "正在解析节点配置", nil)
	nodes, err := config.ParseNodeImportContent(req.Content)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}
	requestedPriority := req.Priority
	if req.Priority != nil {
		if *req.Priority < 0 {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": "节点优先级不能小于 0"})
			return
		}
		for i := range nodes {
			nodes[i].Priority = 0
		}
	}
	ReportNodeImportProgress(r.Context(), 0, len(nodes), 0)
	s.routingMu.Lock()
	defer s.routingMu.Unlock()
	added, skipped, err := s.nodeMgr.ImportConfigNodes(r.Context(), nodes)
	if err != nil {
		s.respondNodeError(w, err)
		return
	}
	priorityProjects := append([]string(nil), req.ProjectIDs...)
	if len(priorityProjects) == 0 && s.hasProjectScope() {
		priorityProjects = []string{s.projectID}
	}
	if requestedPriority != nil && *requestedPriority > 0 && s.projects != nil {
		ids := make([]string, 0, len(added))
		for _, node := range added {
			ids = append(ids, node.StateID())
		}
		if err := s.projects.ApplySharedNodePriorities(ids, *requestedPriority, false, priorityProjects); err != nil {
			s.respondNodeError(w, err)
			return
		}
	}
	response := map[string]any{
		"parsed":  len(nodes),
		"added":   len(added),
		"skipped": skipped,
		"message": fmt.Sprintf("已导入 %d 个节点", len(added)),
	}
	// The WebUI refreshes the list separately. Keep its counts and reload
	// outcome below the async result size limit even for large imports.
	if !req.SummaryOnly {
		response["nodes"] = added
	}
	if len(added) > 0 {
		reporter.Update(80, "正在应用项目配置", nil)
		if err := s.configureAddedNodes(r.Context(), added, nodeInclude, nodeExclude, req.Upstream); err != nil {
			s.respondNodeError(w, err)
			return
		}
		reporter.Update(90, "正在重载节点池", nil)
		s.reloadAfterNodeChange(r.Context(), response, fmt.Sprintf("已导入 %d 个节点并重载生效", len(added)))
	}
	writeJSON(w, response)
}

// handleReload triggers a configuration reload.
func (s *Server) handleReload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if !s.ensureNodeManager(w) {
		return
	}
	if s.enqueueAsyncMutation(w, r, TaskSpec{
		Kind:      "config.reload",
		Scope:     "workspace",
		Exclusive: true,
		Message:   "正在重载配置",
	}, (*Server).handleReload) {
		return
	}

	if err := s.nodeMgr.TriggerReload(r.Context()); err != nil {
		s.respondNodeError(w, err)
		return
	}
	response := map[string]any{
		"message": "重载成功，现有连接已被中断",
	}
	writeJSON(w, response)
}

func (s *Server) ensureNodeManager(w http.ResponseWriter) bool {
	if s.nodeMgr == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"error": "节点管理未启用"})
		return false
	}
	return true
}

func (s *Server) reloadAfterNodeChange(ctx context.Context, response map[string]any, successMessage string) {
	if s.projects == nil {
		if err := s.nodeMgr.TriggerReload(ctx); err != nil {
			response["message"] = "节点配置已保存，但自动重载失败"
			response["reload_error"] = err.Error()
			return
		}
		response["reloaded"] = true
	} else {
		s.reloadSharedSources(ctx, response)
		if _, failed := response["shared_reload_error"]; failed {
			response["message"] = "节点配置已保存，但部分项目重载失败"
			return
		}
	}
	response["message"] = successMessage
}

func (s *Server) respondNodeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrNodeNotFound):
		status = http.StatusNotFound
	case errors.Is(err, ErrNodeConflict), errors.Is(err, ErrInvalidNode), errors.Is(err, ErrInvalidUpstream):
		status = http.StatusBadRequest
	}
	w.WriteHeader(status)
	writeJSON(w, map[string]any{"error": err.Error()})
}

func (s *Server) handleTrafficCalendar(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	month := strings.TrimSpace(r.URL.Query().Get("month"))
	if month == "" {
		month = time.Now().Format("2006-01")
	}
	if _, err := time.Parse("2006-01", month); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "月份必须使用 YYYY-MM 格式"})
		return
	}
	if s.trafficHistory == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"error": "流量历史未启用"})
		return
	}
	result, err := s.trafficHistory.LoadTrafficMonth(month)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, result)
}

// handleTraffic streams real-time traffic from sing-box Clash API as SSE.
// Clash API /traffic returns newline-delimited JSON; each sample is augmented
// with the current project connection count for the fast dashboard telemetry.
func (s *Server) handleTraffic(w http.ResponseWriter, r *http.Request) {
	// Connect to sing-box Clash API
	trafficAPI := s.cfg.TrafficAPI
	if trafficAPI == "" {
		trafficAPI = "http://127.0.0.1:9092/traffic"
	}
	request, err := http.NewRequestWithContext(r.Context(), http.MethodGet, trafficAPI, nil)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		writeJSON(w, map[string]any{"error": "无法创建流量统计请求", "details": err.Error()})
		return
	}
	resp, err := http.DefaultClient.Do(request)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		writeJSON(w, map[string]any{"error": "无法连接到流量统计接口", "details": err.Error()})
		return
	}
	defer resp.Body.Close()

	// Set SSE headers
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	decoder := json.NewDecoder(resp.Body)
	for {
		var sample map[string]any
		if err := decoder.Decode(&sample); err != nil {
			return
		}
		if sample == nil {
			continue
		}
		if s.mgr != nil {
			sample["active_connections"] = s.mgr.ActiveConnections()
		}
		data, err := json.Marshal(sample)
		if err != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return
		}
		flusher.Flush()
	}
}

// handleLogs returns or clears console log content in the in-memory ring buffer.
func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	buffer := s.logBuffer
	if buffer == nil {
		buffer = SharedLogBuffer
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, map[string]any{"logs": buffer.Content()})
	case http.MethodDelete:
		if s.enqueueAsyncMutation(w, r, TaskSpec{
			Kind:      "logs.clear",
			ProjectID: s.projectID,
			Message:   "正在清空日志",
		}, (*Server).handleLogs) {
			return
		}
		buffer.Clear()
		writeJSON(w, map[string]any{"message": "控制台日志已清空"})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// Session management functions

// generateSessionToken creates a cryptographically secure random token.
func (s *Server) generateSessionToken() (string, error) {
	tokenBytes := make([]byte, 32)
	if _, err := rand.Read(tokenBytes); err != nil {
		return "", fmt.Errorf("生成会话令牌失败: %w", err)
	}
	return hex.EncodeToString(tokenBytes), nil
}

// createSession creates a new session with expiration.
func (s *Server) createSession() (*Session, error) {
	token, err := s.generateSessionToken()
	if err != nil {
		return nil, err
	}

	now := time.Now()
	session := &Session{
		Token:     token,
		CreatedAt: now,
		ExpiresAt: now.Add(s.sessionTTL),
	}

	s.sessionMu.Lock()
	s.sessions[token] = session
	s.sessionMu.Unlock()

	return session, nil
}

// validateSession checks if a session token is valid and not expired.
func (s *Server) validateSession(token string) bool {
	s.sessionMu.RLock()
	session, exists := s.sessions[token]
	s.sessionMu.RUnlock()

	if !exists {
		return false
	}

	// Check if expired
	if time.Now().After(session.ExpiresAt) {
		s.sessionMu.Lock()
		delete(s.sessions, token)
		s.sessionMu.Unlock()
		return false
	}

	return true
}

// cleanupExpiredSessions periodically removes expired sessions.
func (s *Server) cleanupExpiredSessions() {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	for range ticker.C {
		now := time.Now()
		s.sessionMu.Lock()
		for token, session := range s.sessions {
			if now.After(session.ExpiresAt) {
				delete(s.sessions, token)
			}
		}
		s.sessionMu.Unlock()
	}
}

// secureCompareStrings performs constant-time string comparison to prevent timing attacks.
func secureCompareStrings(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
