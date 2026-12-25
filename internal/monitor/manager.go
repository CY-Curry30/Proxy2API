package monitor

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"Proxy2API/internal/state"
	"Proxy2API/internal/successrate"

	M "github.com/sagernet/sing/common/metadata"
)

// Config mirrors user settings needed by the monitoring server.
type Config struct {
	Enabled          bool
	StateStore       *state.Store
	Listen           string
	ProbeTarget      string
	ProbeInterval    time.Duration
	ProbeTimeout     time.Duration
	Password         string
	ProxyUsername    string // 代理池的用户名（用于导出）
	ProxyPassword    string // 代理池的密码（用于导出）
	ExternalIP       string // 外部 IP 地址，用于导出时替换 0.0.0.0
	SkipCertVerify   bool   // 全局跳过 SSL 证书验证
	ProbeCoordinator *ProbeCoordinator
	// CatalogProbes resolves multi-project diagnostics once per catalog rebuild.
	CatalogProbes    func() CatalogProbeResolver
	ProbeOwner       string // process-wide probe coordinator owner identity
	ProbeConcurrency int    // 并发探测线程数（批量探测与周期健康检查共用）
	StickyNode       string // 粘性入口指定节点；空值默认选择最低延迟节点
	TrafficAPI       string // Project-specific sing-box Clash traffic endpoint.
	// Cooldown is the project's idle cool-down policy: automatic probing pauses
	// while no application uses the project's nodes.
	Cooldown CooldownSettings
}

// NodeInfo is static metadata about a proxy entry.
type NodeInfo struct {
	RouteFingerprint string `json:"route_fingerprint,omitempty"`
	UpstreamName     string `json:"upstream_name,omitempty"`
	ID               string `json:"id"`
	Order            int    `json:"-"`
	Tag              string `json:"tag"`
	Name             string `json:"name"`
	URI              string `json:"uri"`
	Priority         int    `json:"priority,omitempty"`
	Mode             string `json:"mode"`
	ListenAddress    string `json:"listen_address,omitempty"`
	Port             uint16 `json:"port,omitempty"`
	Username         string `json:"-"`
	Password         string `json:"-"`
	SubscriptionURL  string `json:"-"`
	Source           string `json:"-"`
	Suppressed       bool   `json:"-"`
	// Quarantined marks a node the operator manually moved into the project's
	// "小黑屋". It is applied from the project config on every reload and is
	// never set automatically. Snapshot re-exposes it as `quarantined`.
	Quarantined    bool `json:"-"`
	MaxConnections int  `json:"max_connections"`
}

// TimelineEvent represents a single usage event for debug tracking.
type TimelineEvent struct {
	Time      time.Time `json:"time"`
	Success   bool      `json:"success"`
	LatencyMs int64     `json:"latency_ms"`
	Error     string    `json:"error,omitempty"`
}

const maxTimelineSize = 20

const probeTimeoutParts = 6

// Snapshot is a runtime view of a proxy node.
type Snapshot struct {
	NodeInfo
	ProjectProbe bool   `json:"project_probe,omitempty"`
	IP           string `json:"ip,omitempty"`
	Region       string `json:"region,omitempty"`
	Country      string `json:"country,omitempty"`
	FailureCount int    `json:"failure_count"` // client request connection failures
	SuccessCount int64  `json:"success_count"` // client request connection successes
	// RecentSuccessCount/RecentAttempts describe the sliding window the success
	// scheduler scores. The UI shows this instead of the cumulative ratio, which
	// is dominated by history and barely moves once a node has been running.
	RecentSuccessCount int                 `json:"recent_success_count"`
	RecentAttempts     int                 `json:"recent_attempts"`
	RecentLastAt       time.Time           `json:"recent_last_at"`
	SuccessMetrics     *NodeSuccessMetrics `json:"success_metrics,omitempty"`
	recentTimes        [successrate.WindowLimit]time.Time
	DialLatencyMS      float64 `json:"dial_latency_ms"`
	Recovering         bool    `json:"recovering"`
	recentMask         uint64
	Blacklisted        bool          `json:"blacklisted"`
	BlacklistedUntil   time.Time     `json:"blacklisted_until"`
	ActiveConnections  int32         `json:"active_connections"`
	LastError          string        `json:"last_error,omitempty"`
	LastFailure        time.Time     `json:"last_failure,omitempty"`
	LastSuccess        time.Time     `json:"last_success,omitempty"`
	LastProbedAt       time.Time     `json:"last_probed_at,omitempty"`
	LastProbeLatency   time.Duration `json:"last_probe_latency,omitempty"`
	LastLatencyMs      int64         `json:"last_latency_ms"`
	// LastTraceAt is when the exit location was last refreshed successfully;
	// LastTraceError carries the most recent Trace failure. Trace is decoupled
	// from the health check, so neither field affects Available.
	LastTraceAt      time.Time       `json:"last_trace_at,omitempty"`
	LastTraceError   string          `json:"last_trace_error,omitempty"`
	Available        bool            `json:"available"`
	InitialCheckDone bool            `json:"initial_check_done"`
	Suppressed       bool            `json:"suppressed,omitempty"`
	Quarantined      bool            `json:"quarantined"` // 小黑屋：手动关入，只能手动释放
	Timeline         []TimelineEvent `json:"timeline,omitempty"`
}

// ProbeResult contains connectivity information discovered by a probe.
type ProbeResult struct {
	Latency           time.Duration
	ConnectivityOK    bool
	ConnectivityError string
	IP                string
	Region            string
	Country           string
	TraceOK           bool
	TraceError        string
	TraceAttempts     int
}

// probeFunc runs generate_204 only. Trace has its own function, deadline and
// result application, so neither failures nor cached metadata can affect health.
type probeFunc func(ctx context.Context, report func(ProbeResult)) (ProbeResult, error)

// traceFunc runs only the exit-location (Trace) check. It is a separate function
// because the location lookup is no longer part of the health check: it is
// refreshed on demand instead of on every probe round.
type traceFunc func(ctx context.Context) (ProbeResult, error)
type CatalogProbe func(ctx context.Context, trace bool) (ProbeResult, error)
type CatalogProbeResolver func(NodeInfo) CatalogProbe
type releaseFunc func()

type EntryHandle struct {
	ref *entry
}

type entry struct {
	catalogProbe      CatalogProbe
	info              NodeInfo
	usage             *state.UsageCounter
	ip                string
	region            string
	country           string
	failure           int
	success           int64
	recentMask        uint64    // bit 0 is the most recent dial, 1 = success
	recentCount       uint8     // dials represented in recentMask, capped at 64
	recentLastAt      time.Time // when the most recent dial was recorded
	recentTimes       [successrate.WindowLimit]time.Time
	dialLatencyEWMA   time.Duration
	lastDialAt        time.Time
	circuitFailures   int
	recovering        bool
	timeline          []TimelineEvent
	blacklist         bool
	until             time.Time
	availabilityEpoch uint64
	consecutiveFails  int
	lastError         string
	lastFail          time.Time
	lastOK            time.Time
	lastProbedAt      time.Time
	lastProbe         time.Duration
	lastTraceAt       time.Time
	lastTraceError    string
	active            atomic.Int32
	probe             probeFunc
	trace             traceFunc
	traceGate         chan struct{} // serialize location lookups with cancellable waits
	release           releaseFunc
	blacklistFn       func(time.Duration)
	initialCheckDone  bool
	available         bool
	suppressed        bool
	quarantined       bool
	store             *state.Store
	mu                sync.RWMutex
}

// Manager aggregates all node states for the UI/API.
type Manager struct {
	cfg                Config
	probeDst           M.Socksaddr
	probeHost          string // probe target hostname (TLS SNI when probeTLS is true)
	probePath          string // HTTP request path, including the query string
	probeTLS           bool   // whether the probe target uses HTTPS
	probeTLSInsecure   bool   // global HTTPS certificate verification setting
	probeReady         bool
	probeConcurrency   int
	probeInterval      time.Duration
	probeTimeout       time.Duration
	probeCoordinator   *ProbeCoordinator
	probeOwner         string
	stickyNode         string
	entryExits         map[uint16]string
	probeScheduleCh    chan struct{}
	periodicOnce       sync.Once
	mu                 sync.RWMutex
	nodes              map[string]*entry
	ctx                context.Context
	cancel             context.CancelFunc
	logger             Logger
	stateStore         *state.Store
	usage              *state.UsageTracker
	restoredNodes      map[string]state.NodeRecord
	recoveredCount     atomic.Int32
	asyncMu            sync.Mutex
	asyncStopped       bool
	asyncWG            sync.WaitGroup
	probeCallbackMu    sync.Mutex
	probeCallbackWG    sync.WaitGroup
	probeCallbacksOff  bool
	probeSubscriptions map[string]func()
	catalogProbes      CatalogProbeResolver

	// Sweep progress for the WebUI. probeSweepActive is 1 while probeAllNodes
	// runs; the counters let the dashboard show a live "初始化探测中 3200/8363".
	probeSweepActive atomic.Int32
	probeSweepTotal  atomic.Int32
	probeSweepDone   atomic.Int32
	probeSweepOK     atomic.Int32
	probeSweepFail   atomic.Int32

	// probeGate serializes health-check sweeps. probeAllNodes is triggered from
	// several places concurrently (boot, the configured ticker, and post-reload
	// ProbeAllNow); without this gate two sweeps overlap, corrupt the shared
	// progress counters, and — because each one clears probeSweepActive on
	// return — leave the flag flapping so the dashboard progress bar reappears
	// forever. The gate enforces single-flight and coalesces any trigger that
	// arrives mid-sweep into exactly one follow-up pass (so a reload's newly
	// registered nodes still get probed).
	probeGate        sync.Mutex
	sweepRunning     bool
	sweepCancel      context.CancelFunc
	rerunRequested   bool
	rerunPendingOnly bool

	// cooldown tracks the project's idle cool-down state. While it is active the
	// periodic sweep is skipped; a node application or a manual release clears
	// it and probing resumes.
	cooldown cooldownState
}

// ProbeSweepProgress reports the current health-check sweep progress. active is
// true only while a sweep is running.
func (m *Manager) ProbeSweepProgress() (active bool, done, total, ok, failed int) {
	return m.probeSweepActive.Load() == 1,
		int(m.probeSweepDone.Load()),
		int(m.probeSweepTotal.Load()),
		int(m.probeSweepOK.Load()),
		int(m.probeSweepFail.Load())
}

// Logger interface for logging
type Logger interface {
	Info(args ...any)
	Warn(args ...any)
}

// clampProbeConcurrency is the single source of truth for the periodic probe
// worker count: 0/unset → 32 default, then bounded to [8, 1024]. The high
// ceiling lets large inventories (thousands of nodes) finish the initial sweep
// in minutes instead of ~an hour; fd use is ~2× the worker count, well within a
// raised nofile limit. Used by every write path (NewManager, SetProbeConcurrency)
// so batch and periodic probes can never disagree on the ceiling.
func clampProbeConcurrency(n int) int {
	if n <= 0 {
		n = 32
	}
	if n < 8 {
		n = 8
	}
	if n > 1024 {
		n = 1024
	}
	return n
}

// resolveProbeTarget derives the destination and complete HTTP request target.
// Bare host[:port] values remain supported and use /generate_204 by default.
func resolveProbeTarget(probeTarget string, skipCertVerify bool) (dst M.Socksaddr, host, path string, useTLS, tlsInsecure, ready bool) {
	target := strings.TrimSpace(probeTarget)
	if target == "" {
		return M.Socksaddr{}, "", "", false, false, false
	}
	if !strings.Contains(target, "://") {
		target = "http://" + target
	}
	parsed, err := url.Parse(target)
	if err != nil || parsed.Hostname() == "" {
		return M.Socksaddr{}, "", "", false, false, false
	}

	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return M.Socksaddr{}, "", "", false, false, false
	}
	host = parsed.Hostname()
	port := parsed.Port()
	if port == "" {
		if scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	portNumber := parsePort(port)
	if portNumber == 0 {
		return M.Socksaddr{}, "", "", false, false, false
	}

	path = parsed.EscapedPath()
	if path == "" {
		path = "/generate_204"
	}
	if parsed.RawQuery != "" {
		path += "?" + parsed.RawQuery
	}
	useTLS = scheme == "https"
	return M.ParseSocksaddrHostPort(host, portNumber), host, path, useTLS, skipCertVerify, true
}

// NewManager constructs a manager and pre-validates the probe target.
func NewManager(cfg Config) (*Manager, error) {
	ctx, cancel := context.WithCancel(context.Background())
	if cfg.ProbeInterval <= 0 {
		cfg.ProbeInterval = 5 * time.Minute
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 110 * time.Second
	}
	m := &Manager{
		cfg:                cfg,
		nodes:              make(map[string]*entry),
		ctx:                ctx,
		cancel:             cancel,
		probeConcurrency:   clampProbeConcurrency(cfg.ProbeConcurrency),
		probeInterval:      cfg.ProbeInterval,
		probeTimeout:       cfg.ProbeTimeout,
		probeCoordinator:   cfg.ProbeCoordinator,
		probeOwner:         strings.TrimSpace(cfg.ProbeOwner),
		stickyNode:         strings.TrimSpace(cfg.StickyNode),
		entryExits:         make(map[uint16]string),
		probeScheduleCh:    make(chan struct{}, 1),
		probeSubscriptions: make(map[string]func()),
		stateStore:         cfg.StateStore,
		restoredNodes:      make(map[string]state.NodeRecord),
		usage:              state.NewUsageTracker(nil),
	}
	if cfg.CatalogProbes != nil {
		m.catalogProbes = cfg.CatalogProbes()
	}
	if cfg.StateStore != nil {
		m.usage = cfg.StateStore.UsageTracker()
		restored, err := cfg.StateStore.LoadNodes()
		if err != nil {
			cancel()
			return nil, fmt.Errorf("加载节点运行状态失败: %w", err)
		}
		m.restoredNodes = restored
	}
	m.probeDst, m.probeHost, m.probePath, m.probeTLS, m.probeTLSInsecure, m.probeReady = resolveProbeTarget(cfg.ProbeTarget, cfg.SkipCertVerify)
	m.applyCooldownSettings(cfg.Cooldown)
	return m, nil
}

// SetLogger sets the logger for the manager.
func (m *Manager) SetLogger(logger Logger) {
	m.logger = logger
}

// SetProbeConcurrency updates the worker limit used by periodic health checks.
// Called when the live config changes so WebUI edits apply after a reload.
func (m *Manager) SetProbeConcurrency(n int) {
	n = clampProbeConcurrency(n)
	m.mu.Lock()
	m.probeConcurrency = n
	m.mu.Unlock()
}

// ProbeConcurrency returns the current periodic-probe worker limit (clamped).
func (m *Manager) ProbeConcurrency() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.probeConcurrency
}

// SetProbeSchedule updates the automatic sweep interval and per-node timeout.
func (m *Manager) SetProbeSchedule(interval, timeout time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	if timeout <= 0 {
		timeout = 110 * time.Second
	}
	m.mu.Lock()
	profileChanged := m.probeTimeout != timeout
	m.probeInterval = interval
	m.probeTimeout = timeout
	m.mu.Unlock()
	if profileChanged {
		m.rebindProbeSubscriptions()
	}
	select {
	case m.probeScheduleCh <- struct{}{}:
	default:
	}
}

func (m *Manager) probeSchedule() (time.Duration, time.Duration) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.probeInterval, m.probeTimeout
}

// ProbeAttemptTimeout returns the timeout for one primary request or one
// Trace attempt. The per-node budget reserves two generate_204 requests and
// four optional Trace attempts. Cached locations spend no Trace budget.
func (m *Manager) ProbeAttemptTimeout() time.Duration {
	_, total := m.probeSchedule()
	if total <= 0 {
		total = 110 * time.Second
	}
	return total / probeTimeoutParts
}

// ProbeAfterRelease verifies a node after its blacklist expires or is manually
// cleared. The release path marks the node unavailable before this starts, so it
// cannot re-enter routing until the generate_204 check passes.
func (m *Manager) ProbeAfterRelease(tag string) {
	_, timeout := m.probeSchedule()
	if !m.beginAsyncWork() {
		return
	}
	go func() {
		defer m.asyncWG.Done()
		ctx, cancel := context.WithTimeout(m.ctx, timeout)
		defer cancel()

		_, err := m.ProbeWithResult(ctx, tag)
		if err != nil && m.logger != nil {
			m.logger.Warn("节点解除拉黑后的探测失败 ", tag, ": ", err)
		}
	}()
}

// SetStickyNode selects the only node the sticky listener may use. An empty tag
// restores lowest-latency selection for new sticky bindings.
func (m *Manager) SetStickyNode(tag string) {
	m.mu.Lock()
	m.stickyNode = strings.TrimSpace(tag)
	m.mu.Unlock()
}

func (m *Manager) StickyNode() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.stickyNode
}

// RecordEntryExit records the most recent successful upstream selected by a
// shared listener. The key is the configured listener port, so WebUI labels
// automatically follow settings changes after a reload.
func (m *Manager) RecordEntryExit(port uint16, tag string) {
	tag = strings.TrimSpace(tag)
	if port == 0 || tag == "" {
		return
	}
	m.mu.Lock()
	m.entryExits[port] = tag
	m.mu.Unlock()
}

func (m *Manager) EntryExits() map[uint16]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make(map[uint16]string, len(m.entryExits))
	for port, tag := range m.entryExits {
		result[port] = tag
	}
	return result
}

// SetSubscriptionEnabled suppresses or restores every registered node owned
// by one subscription without deleting its runtime state.
func (m *Manager) SetSubscriptionEnabled(rawURL string, enabled bool) {
	m.mu.RLock()
	entries := make([]*entry, 0)
	for _, e := range m.nodes {
		e.mu.RLock()
		owned := e.info.SubscriptionURL == rawURL
		e.mu.RUnlock()
		if owned {
			entries = append(entries, e)
		}
	}
	m.mu.RUnlock()
	for _, e := range entries {
		e.mu.Lock()
		e.suppressed = !enabled
		e.persistLocked(false) // 批量 suppress 异步持久化，避免循环中的同步写竞争
		e.mu.Unlock()
	}
}

func (m *Manager) HasSubscriptionNodes(rawURL string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, e := range m.nodes {
		e.mu.RLock()
		owned := e.info.SubscriptionURL == rawURL
		e.mu.RUnlock()
		if owned {
			return true
		}
	}
	return false
}

// SetProbeTarget re-derives the probe destination and strict-TLS decision from
// the live config so WebUI changes to probe_target / skip_cert_verify take
// effect after a reload without a full process restart. The monitor Manager is
// a long-lived singleton, so without this the startup-time target/TLS mode
// would persist until the process restarts.
func (m *Manager) SetProbeTarget(probeTarget string, skipCertVerify bool) {
	dst, host, path, useTLS, tlsInsecure, ready := resolveProbeTarget(probeTarget, skipCertVerify)
	m.mu.Lock()
	profileChanged := m.probeDst != dst || m.probeHost != host || m.probePath != path ||
		m.probeTLS != useTLS || m.probeTLSInsecure != tlsInsecure
	m.probeDst, m.probeHost, m.probePath = dst, host, path
	m.probeTLS, m.probeTLSInsecure, m.probeReady = useTLS, tlsInsecure, ready
	m.mu.Unlock()
	if profileChanged {
		m.rebindProbeSubscriptions()
	}
}

// StartPeriodicHealthCheck starts a background goroutine that periodically checks all nodes.
// interval: how often to check (e.g., 30 * time.Second)
// timeout: timeout for each probe (e.g., 10 * time.Second)
func (m *Manager) StartPeriodicHealthCheck(interval, timeout time.Duration) {
	m.SetProbeSchedule(interval, timeout)
	m.periodicOnce.Do(func() {
		if !m.beginAsyncWork() {
			return
		}
		go func() {
			defer m.asyncWG.Done()
			// Startup only arms the timer. Initial probing is manual; automatic
			// probing begins after the first configured interval elapses.
			currentInterval, _ := m.probeSchedule()
			timer := time.NewTimer(currentInterval)
			defer timer.Stop()

			for {
				select {
				case <-m.ctx.Done():
					return
				case <-timer.C:
					_, currentTimeout := m.probeSchedule()
					// A project in cool-down has had no application for a while:
					// skip the sweep entirely instead of burning a full probe
					// round on nodes nobody is using. MarkApplied clears the
					// state and refreshes health data on demand.
					if m.CooldownActive() {
						m.announceCooldownOnce()
					} else {
						m.probeAllNodes(currentTimeout)
					}
					currentInterval, _ = m.probeSchedule()
					timer.Reset(currentInterval)
				case <-m.probeScheduleCh:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					currentInterval, _ = m.probeSchedule()
					timer.Reset(currentInterval)
				}
			}
		}()
	})

	if m.logger != nil {
		m.logger.Info("周期健康检查已启动，间隔：", interval)
	}
}

// ProbeAllNow triggers a one-time health check on all nodes (e.g. after reload).
func (m *Manager) ProbeAllNow(timeout time.Duration) {
	if !m.beginAsyncWork() {
		return
	}
	defer m.asyncWG.Done()
	m.probeNodes(timeout, false)
}

// ProbePendingNow checks only nodes without a restored/previous health result.
// Subscription refreshes use it so unchanged nodes keep their project-local
// state instead of being needlessly re-probed after every reload.
func (m *Manager) ProbePendingNow(timeout time.Duration) {
	if !m.beginAsyncWork() {
		return
	}
	defer m.asyncWG.Done()
	m.probeNodes(timeout, true)
}

func (m *Manager) beginAsyncWork() bool {
	m.asyncMu.Lock()
	defer m.asyncMu.Unlock()
	if m.asyncStopped {
		return false
	}
	m.asyncWG.Add(1)
	return true
}

// probeAllNodes runs a health-check sweep, but only one at a time. If a sweep is
// already in flight, the request is coalesced: exactly one additional sweep runs
// after the current one finishes, so triggers that arrive mid-sweep (e.g. a
// reload registering new nodes) are honored without stacking up overlapping
// sweeps that would corrupt the shared progress counters and wedge the WebUI
// progress bar "active" flag on.
func (m *Manager) probeAllNodes(timeout time.Duration) {
	m.probeNodes(timeout, false)
}

func (m *Manager) probeNodes(timeout time.Duration, pendingOnly bool) {
	m.probeGate.Lock()
	if m.sweepRunning {
		// A sweep is running: request one follow-up pass and return. The running
		// sweep will pick this up when it drains the gate.
		hadRerun := m.rerunRequested
		m.rerunRequested = true
		if !hadRerun {
			m.rerunPendingOnly = pendingOnly
		}
		if !pendingOnly {
			m.rerunPendingOnly = false
		}
		m.probeGate.Unlock()
		return
	}
	sweepCtx, sweepCancel := context.WithCancel(m.ctx)
	m.sweepRunning = true
	m.sweepCancel = sweepCancel
	m.probeGate.Unlock()

	currentPendingOnly := pendingOnly
	for {
		m.runProbeSweep(sweepCtx, timeout, currentPendingOnly)

		m.probeGate.Lock()
		if sweepCtx.Err() != nil {
			m.rerunRequested = false
			m.rerunPendingOnly = false
			m.sweepRunning = false
			m.sweepCancel = nil
			m.probeGate.Unlock()
			sweepCancel()
			return
		}
		if m.rerunRequested {
			m.rerunRequested = false
			currentPendingOnly = m.rerunPendingOnly
			m.rerunPendingOnly = false
			m.probeGate.Unlock()
			continue // A trigger arrived mid-sweep; run exactly one more pass.
		}
		m.sweepRunning = false
		m.sweepCancel = nil
		m.probeGate.Unlock()
		sweepCancel()
		return
	}
}

// CancelProbeSweep cancels the active periodic/reload health-check sweep and
// drops any coalesced follow-up pass. Completed node results remain intact.
func (m *Manager) CancelProbeSweep() bool {
	m.probeGate.Lock()
	if !m.sweepRunning {
		m.probeGate.Unlock()
		return false
	}
	cancel := m.sweepCancel
	m.rerunRequested = false
	m.rerunPendingOnly = false
	m.probeGate.Unlock()
	if cancel != nil {
		cancel()
	}
	return true
}

// runProbeSweep checks all registered nodes concurrently. It is only ever
// invoked by probeAllNodes, which guarantees single-flight execution, so the
// shared probeSweep* progress counters are never written by two sweeps at once.
func (m *Manager) runProbeSweep(sweepCtx context.Context, timeout time.Duration, pendingOnly bool) {
	m.mu.RLock()
	entries := make([]*entry, 0, len(m.nodes))
	for _, e := range m.nodes {
		e.mu.RLock()
		suppressed := e.suppressed
		initialCheckDone := e.initialCheckDone
		e.mu.RUnlock()
		if !suppressed && (!pendingOnly || !initialCheckDone) {
			entries = append(entries, e)
		}
	}
	m.mu.RUnlock()

	if len(entries) == 0 {
		return
	}

	if m.logger != nil {
		m.logger.Info("开始对 ", len(entries), " 个节点进行健康检查")
	}

	// Publish sweep progress for the WebUI. Reset counters, mark active, and
	// clear the active flag when the sweep returns.
	m.probeSweepTotal.Store(int32(len(entries)))
	m.probeSweepDone.Store(0)
	m.probeSweepOK.Store(0)
	m.probeSweepFail.Store(0)
	m.probeSweepActive.Store(1)
	defer m.probeSweepActive.Store(0)

	m.mu.RLock()
	workerLimit := m.probeConcurrency
	m.mu.RUnlock()
	if workerLimit < 8 {
		workerLimit = 8
	}
	sem := make(chan struct{}, workerLimit)
	var wg sync.WaitGroup
	var availableCount atomic.Int32
	var failedCount atomic.Int32

launchProbes:
	for _, e := range entries {
		if sweepCtx.Err() != nil {
			break
		}
		e.mu.RLock()
		probeFn := e.probe
		tag := e.info.Tag
		e.mu.RUnlock()

		if probeFn == nil {
			// 健康判定只看 generate_204：Trace 只是出口位置的补充手段，
			// 没有探测函数的节点既拿不到状态也拿不到延迟，按失败记录。
			probeErr := errors.New("该节点不支持探测")
			e.applyProbeResult(ProbeResult{}, probeErr, e.currentAvailabilityEpoch())
			failedCount.Add(1)
			m.probeSweepFail.Add(1)
			m.probeSweepDone.Add(1)
			continue
		}

		select {
		case sem <- struct{}{}:
		case <-sweepCtx.Done():
			break launchProbes
		}
		wg.Add(1)
		go func(entry *entry, probe probeFunc, tag string) {
			defer wg.Done()
			defer func() { <-sem }()

			ctx, cancel := context.WithTimeout(sweepCtx, timeout)
			defer cancel()

			availabilityEpoch := entry.currentAvailabilityEpoch()
			result, err := m.executeNodeProbe(ctx, entry, probe, false)
			if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
				return
			}

			entry.mu.RLock()
			uri := entry.info.URI
			entry.mu.RUnlock()
			if err != nil {
				failedCount.Add(1)
				m.probeSweepFail.Add(1)
			} else {
				availableCount.Add(1)
				m.probeSweepOK.Add(1)
			}
			entry.applyProbeResult(result, err, availabilityEpoch)
			m.refreshMissingLocation(ctx, entry, result)
			m.probeSweepDone.Add(1)

			if err != nil && m.logger != nil {
				m.logger.Warn("探测失败: ", FormatProbeFailure(tag, uri, err))
			}
		}(e, probeFn, tag)
	}
	wg.Wait()

	if sweepCtx.Err() != nil {
		if m.logger != nil {
			m.logger.Info("健康检查已取消：已完成 ", m.probeSweepDone.Load(), "/", len(entries), " 个节点")
		}
	} else if m.logger != nil {
		m.logger.Info("健康检查完成：", availableCount.Load(), " 个可用，", failedCount.Load(), " 个失败")
	}
}

// Stop stops the periodic health check.
func (m *Manager) Stop() {
	m.asyncMu.Lock()
	m.asyncStopped = true
	if m.cancel != nil {
		m.cancel()
	}
	m.asyncMu.Unlock()
	m.probeCallbackMu.Lock()
	m.probeCallbacksOff = true
	m.probeCallbackMu.Unlock()
	m.mu.Lock()
	unsubscribers := m.probeSubscriptions
	m.probeSubscriptions = make(map[string]func())
	m.mu.Unlock()
	for _, unsubscribe := range unsubscribers {
		unsubscribe()
	}
	m.asyncWG.Wait()
	m.probeCallbackWG.Wait()
}

func parsePort(value string) uint16 {
	p, err := strconv.Atoi(value)
	if err != nil || p <= 0 || p > 65535 {
		return 80
	}
	return uint16(p)
}

// Register ensures a node is tracked and returns its entry.
func (m *Manager) Register(info NodeInfo) *EntryHandle {
	m.mu.Lock()
	subscriptionURL := ""
	if info.Source == "subscription" {
		subscriptionURL = info.SubscriptionURL
	}
	usage := m.usage.Counter(info.ID, subscriptionURL)
	e, ok := m.nodes[info.Tag]
	if !ok {
		e = &entry{
			info:        info,
			suppressed:  info.Suppressed,
			quarantined: info.Quarantined,
			timeline:    make([]TimelineEvent, 0, maxTimelineSize),
			store:       m.stateStore,
			usage:       usage,
		}
		if m.catalogProbes != nil {
			e.catalogProbe = m.catalogProbes(info)
		}
		if restored, found := m.restoredNodes[info.ID]; found && restored.RouteFingerprint == info.RouteFingerprint {
			e.restore(restored)
			m.recoveredCount.Add(1)
		}
		m.nodes[info.Tag] = e
	} else {
		e.mu.Lock()
		e.info = info
		e.usage = usage
		e.suppressed = info.Suppressed
		e.store = m.stateStore
		// e.quarantined is deliberately NOT re-derived from info here.
		//
		// Pool metadata is a build-time snapshot of the project config, and
		// multiple listeners register the same node separately during startup.
		// Re-applying that stale value could undo an operator's decision to move
		// the node in or out of the black room through the API. Config-driven
		// changes still reach the runtime because every
		// reload clears the entries (ClearNodes) before re-registering them, and
		// a stopped project builds its entries from a freshly loaded config.
		e.persistLocked(false)
		e.mu.Unlock()
	}
	m.mu.Unlock()
	m.subscribeProbeEntry(e)
	return &EntryHandle{ref: e}
}

// ClearNodes removes all registered nodes. Call before re-registering
// during a config reload so stale entries don't persist in the dashboard.
func (m *Manager) ClearNodes() {
	var routes CatalogProbeResolver
	if m.cfg.CatalogProbes != nil {
		routes = m.cfg.CatalogProbes()
	}
	m.mu.Lock()
	m.catalogProbes = routes
	records := make([]state.NodeRecord, 0, len(m.nodes))
	for _, e := range m.nodes {
		e.mu.Lock()
		if e.store != nil && e.info.ID != "" {
			records = append(records, e.stateRecordLocked())
		}
		e.store = nil
		e.mu.Unlock()
	}
	if m.stateStore != nil {
		if err := m.stateStore.SaveNodesNow(records); err != nil && m.logger != nil {
			m.logger.Warn("清空监控数据前保存节点状态失败: ", err)
		}
		if restored, err := m.stateStore.LoadNodes(); err == nil {
			m.restoredNodes = restored
		} else if m.logger != nil {
			m.logger.Warn("重新加载已保存的节点状态失败: ", err)
		}
	}
	m.nodes = make(map[string]*entry)
	m.entryExits = make(map[uint16]string)
	m.recoveredCount.Store(0)
	unsubscribers := m.probeSubscriptions
	m.probeSubscriptions = make(map[string]func())
	m.mu.Unlock()
	for _, unsubscribe := range unsubscribers {
		unsubscribe()
	}
}

func (m *Manager) HasRecoveredNodes() bool {
	return m.recoveredCount.Load() > 0
}

// DestinationForProbe exposes the configured destination and HTTP target.
func (m *Manager) DestinationForProbe() (dest M.Socksaddr, host, path string, useTLS, tlsInsecure, ok bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.probeReady {
		return M.Socksaddr{}, "", "", false, false, false
	}
	return m.probeDst, m.probeHost, m.probePath, m.probeTLS, m.probeTLSInsecure, true
}

// Snapshot returns a sorted copy of current node states.
// If onlyAvailable is true, only returns nodes that passed initial health check.
func (m *Manager) Snapshot() []Snapshot {
	return m.SnapshotFiltered(false)
}

// SnapshotVisible excludes nodes belonging to paused subscriptions.
func (m *Manager) SnapshotVisible() []Snapshot {
	all := m.SnapshotFiltered(false)
	visible := all[:0]
	for _, snap := range all {
		if !snap.Suppressed {
			visible = append(visible, snap)
		}
	}
	return visible
}

// ActiveConnections returns the live project connection count without
// building and sorting a full node snapshot on every telemetry update.
func (m *Manager) ActiveConnections() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var total int64
	for _, node := range m.nodes {
		total += int64(node.active.Load())
	}
	return total
}

// SnapshotFiltered returns a sorted copy of current node states.
// If onlyAvailable is true, only returns nodes that have completed their initial
// health check and are currently available. This ensures the export function and
// the "healthy online" count in the WebUI use the same strict criterion: a node
// must be verified available, not merely "not yet proven unavailable".
func (m *Manager) SnapshotFiltered(onlyAvailable bool) []Snapshot {
	m.mu.RLock()
	list := make([]*entry, 0, len(m.nodes))
	for _, e := range m.nodes {
		list = append(list, e)
	}
	m.mu.RUnlock()
	snapshots := make([]Snapshot, 0, len(list))
	for _, e := range list {
		snap := e.snapshot()
		// When onlyAvailable is true, apply the same strict filter as the
		// "healthy online" statistic: InitialCheckDone && Available. This
		// excludes unchecked nodes (which the old logic optimistically included)
		// so export count matches the WebUI display. Manually quarantined nodes
		// are excluded too: they are healthy but deliberately out of routing, so
		// they must not leak into exports or "online" listings.
		if onlyAvailable && (snap.Suppressed || snap.Quarantined || !snap.InitialCheckDone || !snap.Available || snap.Blacklisted) {
			continue
		}
		snapshots = append(snapshots, snap)
	}
	// 按延迟排序（延迟小的在前面，未测试的排在最后）
	sort.Slice(snapshots, func(i, j int) bool {
		latencyI := snapshots[i].LastLatencyMs
		latencyJ := snapshots[j].LastLatencyMs
		// -1 表示未测试，排在最后
		if latencyI < 0 && latencyJ < 0 {
			return snapshots[i].Name < snapshots[j].Name // 都未测试时按名称排序
		}
		if latencyI < 0 {
			return false // i 未测试，排在后面
		}
		if latencyJ < 0 {
			return true // j 未测试，i 排在前面
		}
		if latencyI == latencyJ {
			return snapshots[i].Name < snapshots[j].Name // 延迟相同时按名称排序
		}
		return latencyI < latencyJ
	})
	return snapshots
}

// Probe triggers a manual health check.
// It updates the full availability state (available / initialCheckDone / lastOK /
// lastError) so that manual and batch probes are reflected in the dashboard and
// SnapshotFiltered results immediately, matching the behaviour of the periodic
// probeAllNodes loop.
func (m *Manager) Probe(ctx context.Context, tag string) (time.Duration, error) {
	result, err := m.ProbeWithResult(ctx, tag)
	return result.Latency, err
}

// ProbeWithResult triggers a manual health check and returns both latency and
// display-only metadata probe details.
func (m *Manager) ProbeWithResult(ctx context.Context, tag string) (ProbeResult, error) {
	return m.probeWithResult(ctx, tag, true)
}

// ProbeConnectivity checks health without consuming the remaining deadline on
// a location lookup while other project routes still need to be checked.
func (m *Manager) ProbeConnectivity(ctx context.Context, tag string) (ProbeResult, error) {
	return m.probeWithResult(ctx, tag, false)
}

func (m *Manager) probeWithResult(ctx context.Context, tag string, location bool) (ProbeResult, error) {
	e, err := m.entry(tag)
	if err != nil {
		return ProbeResult{}, err
	}
	e.mu.RLock()
	probe := e.probe
	suppressed := e.suppressed
	e.mu.RUnlock()
	if probe == nil {
		return ProbeResult{}, errors.New("该节点不支持探测")
	}
	if suppressed {
		return ProbeResult{}, errors.New("节点属于已暂停的订阅")
	}

	availabilityEpoch := e.currentAvailabilityEpoch()
	result, err := m.executeNodeProbe(ctx, e, probe, true)
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return result, err
	}

	e.applyProbeResult(result, err, availabilityEpoch)
	// Commit health before any location lookup. A slow/failed Trace must never
	// turn a successful generate_204 result into a node failure.
	if location {
		result = m.refreshMissingLocation(ctx, e, result)
	}
	return result, err
}

// TraceNode runs only the exit-location (Trace) check for one node and records
// the result. It is the manual counterpart of the conditional Trace a probe
// performs when a node still lacks IP / region data. Availability, latency and
// blacklist state are untouched.
func (m *Manager) TraceNode(ctx context.Context, tag string) (ProbeResult, error) {
	e, err := m.entry(tag)
	if err != nil {
		return ProbeResult{}, err
	}
	return m.runTrace(ctx, e, false)
}

func (m *Manager) runTrace(ctx context.Context, e *entry, onlyMissing bool) (ProbeResult, error) {
	e.mu.Lock()
	if e.traceGate == nil {
		e.traceGate = make(chan struct{}, 1)
	}
	gate := e.traceGate
	e.mu.Unlock()
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return ProbeResult{TraceError: ctx.Err().Error()}, ctx.Err()
	}
	if ctx.Err() != nil {
		return ProbeResult{TraceError: ctx.Err().Error()}, ctx.Err()
	}
	e.mu.RLock()
	trace := e.trace
	suppressed := e.suppressed
	if e.catalogProbe != nil {
		trace = func(ctx context.Context) (ProbeResult, error) { return e.catalogProbe(ctx, true) }
	}
	missing := strings.TrimSpace(e.ip) == "" || strings.TrimSpace(e.region) == ""
	e.mu.RUnlock()
	if onlyMissing && !missing {
		return ProbeResult{}, nil
	}
	if suppressed {
		return ProbeResult{}, errors.New("节点属于已暂停的订阅")
	}
	if trace == nil {
		return ProbeResult{}, errors.New("该节点不支持位置探测")
	}
	result, err := executeTrace(ctx, trace)
	if errors.Is(ctx.Err(), context.Canceled) {
		return result, err
	}
	e.applyTraceResult(result, err)
	return result, err
}

// refreshMissingLocation is deliberately outside the shared health cache. Each
// project decides from its own persisted metadata whether it needs a lookup.
// A failed generate_204 skips it entirely: the node is unreachable, so a Trace
// would only burn four more attempts on a dead link every round. The manual
// Trace action still bypasses this and can fill the location on demand.
func (m *Manager) refreshMissingLocation(ctx context.Context, e *entry, result ProbeResult) ProbeResult {
	if !result.ConnectivityOK {
		return result
	}
	e.mu.RLock()
	missing := strings.TrimSpace(e.ip) == "" || strings.TrimSpace(e.region) == ""
	// Mirror runTrace: project-probe nodes have no e.trace but can still trace
	// through catalogProbe. Checking only e.trace skipped them forever.
	canTrace := e.trace != nil || e.catalogProbe != nil
	e.mu.RUnlock()
	if !missing || !canTrace || ctx.Err() != nil {
		return result
	}
	location, _ := m.runTrace(ctx, e, true)
	return mergeProbeResult(result, location)
}

// executeTrace enforces the caller's deadline even for outbounds that do not
// promptly honor cancellation. Late results are discarded, never applied.
func executeTrace(ctx context.Context, trace traceFunc) (ProbeResult, error) {
	type outcome struct {
		result ProbeResult
		err    error
	}
	ch := make(chan outcome, 1)
	go func() {
		result, err := trace(ctx)
		ch <- outcome{result, err}
	}()
	select {
	case out := <-ch:
		if ctx.Err() != nil {
			return ProbeResult{TraceError: ctx.Err().Error()}, ctx.Err()
		}
		if out.err == nil && !out.result.TraceOK {
			out.err = errors.New("Trace 没有返回有效的出口位置")
		}
		if out.err != nil && out.result.TraceError == "" {
			out.result.TraceError = out.err.Error()
		}
		return out.result, out.err
	case <-ctx.Done():
		return ProbeResult{TraceError: ctx.Err().Error()}, ctx.Err()
	}
}

// executeProbe enforces the outer deadline while retaining sub-probe progress.
// Some outbound protocols do not promptly honor context cancellation, so the
// probe still runs in a goroutine. Progress is merged synchronously before it is
// applied, which prevents an outer timeout from replacing a successful latency
// or location result with a zero-value ProbeResult.
func executeProbe(ctx context.Context, probe probeFunc, onProgress func(ProbeResult)) (ProbeResult, error) {
	type probeOutcome struct {
		result ProbeResult
		err    error
	}

	var progressMu sync.Mutex
	var latest ProbeResult
	report := func(update ProbeResult) {
		if ctx.Err() != nil {
			return
		}
		progressMu.Lock()
		latest = mergeProbeResult(latest, update)
		snapshot := latest
		progressMu.Unlock()
		if onProgress != nil {
			onProgress(snapshot)
		}
	}

	resCh := make(chan probeOutcome, 1)
	go func() {
		result, err := probe(ctx, report)
		resCh <- probeOutcome{result: result, err: err}
	}()

	select {
	case out := <-resCh:
		progressMu.Lock()
		result := mergeProbeResult(latest, out.result)
		progressMu.Unlock()
		return result, out.err
	case <-ctx.Done():
		progressMu.Lock()
		result := latest
		progressMu.Unlock()
		return result, ctx.Err()
	}
}

// executeNodeProbe routes a probe through the process-wide coordinator when
// one is configured. Availability, blacklist and failure counters remain
// project-local; only the expensive network check is shared.
func (m *Manager) executeNodeProbe(ctx context.Context, e *entry, probe probeFunc, force bool) (ProbeResult, error) {
	if e.catalogProbe != nil {
		return e.catalogProbe(ctx, false)
	}
	if m.probeCoordinator == nil {
		return executeProbe(ctx, probe, e.applyProbeProgress)
	}
	key := m.probeCacheKey(e)
	m.mu.RLock()
	maxAge := m.probeInterval
	m.mu.RUnlock()
	if maxAge <= 0 {
		maxAge = 5 * time.Minute
	}
	return m.probeCoordinator.ExecuteOwned(ctx, m.probeOwner, key, maxAge, force, probe, e.applyProbeProgress)
}

func (m *Manager) probeCacheKey(e *entry) string {
	e.mu.RLock()
	id := e.info.ID
	routeFingerprint := e.info.RouteFingerprint
	if id == "" {
		id = e.info.URI
	}
	e.mu.RUnlock()
	m.mu.RLock()
	defer m.mu.RUnlock()
	return fmt.Sprintf("%s\x00%s\x00%d\x00%s\x00%s\x00%t\x00%t\x00%d", id+"\x00"+routeFingerprint, m.probeDst.AddrString(), m.probeDst.Port, m.probeHost, m.probePath, m.probeTLS, m.probeTLSInsecure, m.probeTimeout)
}

func (m *Manager) subscribeProbeEntry(e *entry) {
	if m.probeCoordinator == nil || m.probeOwner == "" || e == nil || e.catalogProbe != nil {
		return
	}
	key := m.probeCacheKey(e)
	tag := ""
	e.mu.RLock()
	tag = e.info.Tag
	e.mu.RUnlock()
	m.probeCallbackMu.Lock()
	if m.probeCallbacksOff {
		m.probeCallbackMu.Unlock()
		return
	}
	unsubscribe := m.probeCoordinator.Subscribe(key, m.probeOwner, func(result ProbeResult, err error) {
		if !m.beginProbeCallback() {
			return
		}
		defer m.probeCallbackWG.Done()
		m.mu.RLock()
		current := m.nodes[tag] == e
		m.mu.RUnlock()
		// Unsubscribe cannot retract a notification already copied by the
		// coordinator. Ignore such a stale result if the node's effective probe
		// profile changed while that notification was in flight.
		if !current || m.probeCacheKey(e) != key {
			return
		}
		e.applyProbeResult(result, err, e.currentAvailabilityEpoch())
		// Shared results carry health only. Without this, a monitor that mostly
		// receives results from other projects (the shared catalog behind the
		// global view) never looks up exit IP/region and shows Other / -.
		if err == nil {
			m.mu.RLock()
			timeout := m.probeTimeout
			m.mu.RUnlock()
			if timeout <= 0 {
				timeout = 10 * time.Second
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			m.refreshMissingLocation(ctx, e, result)
		}
	})
	m.mu.Lock()
	if current := m.nodes[tag]; current != e {
		m.mu.Unlock()
		m.probeCallbackMu.Unlock()
		unsubscribe()
		return
	}
	old := m.probeSubscriptions[tag]
	m.probeSubscriptions[tag] = unsubscribe
	m.mu.Unlock()
	m.probeCallbackMu.Unlock()
	if old != nil {
		old()
	}
}

func (m *Manager) rebindProbeSubscriptions() {
	if m.probeCoordinator == nil || m.probeOwner == "" {
		return
	}
	m.mu.Lock()
	old := m.probeSubscriptions
	m.probeSubscriptions = make(map[string]func(), len(m.nodes))
	entries := make([]*entry, 0, len(m.nodes))
	for _, e := range m.nodes {
		entries = append(entries, e)
	}
	m.mu.Unlock()
	for _, unsubscribe := range old {
		unsubscribe()
	}
	for _, e := range entries {
		m.subscribeProbeEntry(e)
	}
}

func (m *Manager) beginProbeCallback() bool {
	m.probeCallbackMu.Lock()
	defer m.probeCallbackMu.Unlock()
	if m.probeCallbacksOff {
		return false
	}
	m.probeCallbackWG.Add(1)
	return true
}

func mergeProbeResult(current, update ProbeResult) ProbeResult {
	if update.ConnectivityOK {
		current.ConnectivityOK = true
		current.ConnectivityError = ""
		current.Latency = update.Latency
	} else if update.ConnectivityError != "" {
		current.ConnectivityError = update.ConnectivityError
	}

	if update.TraceOK {
		current.TraceOK = true
		current.TraceError = ""
		current.IP = update.IP
		current.Region = update.Region
		current.Country = update.Country
	} else if update.TraceError != "" {
		current.TraceError = update.TraceError
	}
	if update.TraceAttempts > current.TraceAttempts {
		current.TraceAttempts = update.TraceAttempts
	}
	return current
}

// Release clears blacklist state for the given node.
func (m *Manager) Release(tag string) error {
	e, err := m.entry(tag)
	if err != nil {
		return err
	}
	e.mu.RLock()
	release := e.release
	wasBlacklisted := e.blacklist
	e.mu.RUnlock()
	if release == nil {
		return errors.New("该节点不支持解除拉黑")
	}
	release()

	// A release callback normally clears this entry through the pool's shared
	// state. If that link is stale or missing, keep the requested manager state
	// consistent and trigger the same verification probe directly.
	if wasBlacklisted {
		e.mu.RLock()
		stillBlacklisted := e.blacklist
		e.mu.RUnlock()
		if stillBlacklisted {
			e.clearBlacklist()
			m.ProbeAfterRelease(tag)
		}
	}
	return nil
}

// ManualBlacklist manually blacklists a node for the given duration.
func (m *Manager) ManualBlacklist(tag string, duration time.Duration) error {
	e, err := m.entry(tag)
	if err != nil {
		return err
	}
	e.mu.RLock()
	fn := e.blacklistFn
	e.mu.RUnlock()

	if fn != nil {
		// Blacklist in pool shared state (affects routing)
		fn(duration)
	}
	// Also mark in monitor state (affects UI display)
	e.blacklistUntil(time.Now().Add(duration))
	return nil
}

// SetQuarantined moves a node into or out of this project's manual quarantine
// ("小黑屋").
//
// The project config owns the persisted state; this only mirrors it onto the
// live entry so routing and the WebUI react immediately, without waiting for a
// reload. Unlike the failure blacklist there is no timer and no duration: a
// quarantined node stays out of the pool until it is manually released.
func (m *Manager) SetQuarantined(tag string, quarantined bool) error {
	e, err := m.entry(tag)
	if err != nil {
		return err
	}
	e.setQuarantined(quarantined)
	return nil
}

func (m *Manager) entry(tag string) (*entry, error) {
	m.mu.RLock()
	e, ok := m.nodes[tag]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("节点 %s 不存在", tag)
	}
	return e, nil
}

// healthyLocked reports whether the node is in the state the WebUI renders as
// 「在线 Healthy」. Callers must hold e.mu. It is the single predicate behind the
// "只有健康节点才暴露延迟" rule, so it must stay in sync with the status chain in
// renderNodes (quarantined → blacklisted → !initial_check_done → !available → healthy).
func (e *entry) healthyLocked() bool {
	return e.initialCheckDone && e.available && !e.blacklist && !e.quarantined && !e.suppressed
}

func (e *entry) snapshot() Snapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// 延迟只在节点健康时对外暴露：未测试 / 异常 / 拉黑 / 小黑屋 / 订阅暂停一律给 -1，
	// 免得非健康状态旁边还挂着一个读数。原始读数仍留在 e.lastProbe 里，供延迟调度
	// （EntryHandle.LastLatency）、时间线与状态持久化使用；LastProbeLatency 同样保持
	// 原始值不参与门控，它被 boxmgr 用来写 state db。
	latencyMs := int64(-1)
	if e.lastProbe > 0 && e.healthyLocked() {
		latencyMs = e.lastProbe.Milliseconds()
		if latencyMs == 0 {
			latencyMs = 1
		}
	}

	var timelineCopy []TimelineEvent
	if len(e.timeline) > 0 {
		timelineCopy = make([]TimelineEvent, len(e.timeline))
		copy(timelineCopy, e.timeline)
	}

	return Snapshot{
		NodeInfo:           e.info,
		ProjectProbe:       e.catalogProbe != nil,
		IP:                 e.ip,
		Region:             e.region,
		Country:            e.country,
		FailureCount:       e.failure,
		SuccessCount:       e.success,
		RecentSuccessCount: bits.OnesCount64(e.recentMask),
		RecentAttempts:     int(e.recentCount),
		RecentLastAt:       e.recentLastAt,
		recentMask:         e.recentMask,
		recentTimes:        e.recentTimes,
		DialLatencyMS:      float64(e.dialLatencyEWMA) / float64(time.Millisecond),
		Recovering:         e.recovering,
		Blacklisted:        e.blacklist,
		BlacklistedUntil:   e.until,
		ActiveConnections:  e.active.Load(),
		LastError:          e.lastError,
		LastFailure:        e.lastFail,
		LastSuccess:        e.lastOK,
		LastProbedAt:       e.lastProbedAt,
		LastProbeLatency:   e.lastProbe,
		LastLatencyMs:      latencyMs,
		LastTraceAt:        e.lastTraceAt,
		LastTraceError:     e.lastTraceError,
		Available:          e.available,
		InitialCheckDone:   e.initialCheckDone,
		Suppressed:         e.suppressed,
		Quarantined:        e.quarantined,
		Timeline:           timelineCopy,
	}
}

func (e *entry) restore(record state.NodeRecord) {
	e.ip = record.IP
	e.region = record.Region
	e.country = record.Country
	e.failure = record.FailureCount
	e.success = record.SuccessCount
	e.consecutiveFails = record.ConsecutiveFails
	e.blacklist = record.Blacklisted
	e.until = record.BlacklistedUntil
	e.lastError = record.LastError
	e.lastFail = record.LastFailure
	e.lastOK = record.LastSuccess
	e.lastProbedAt = record.LastProbedAt
	e.lastProbe = record.LastProbeLatency
	e.initialCheckDone = record.InitialCheckDone
	e.available = record.Available && !record.Blacklisted
	e.recentMask = record.RecentMask
	e.recentCount = record.RecentCount
	if e.recentCount > successWindowSize {
		e.recentCount = successWindowSize
	}
	e.recentLastAt = record.RecentLastAt
	if e.recentCount == 0 && (e.success > 0 || e.failure > 0) {
		// Upgrade path: this record predates the sliding window, so seed it from
		// the cumulative ratio instead of making every node look cold.
		e.recentMask, e.recentCount = synthesizeRecentWindow(int(e.success), int(e.success)+e.failure)
		e.recentLastAt = latestOf(record.LastSuccess, record.LastFailure)
	}
	copy(e.recentTimes[:], record.RecentTimes)
	if len(record.RecentTimes) == 0 {
		for i := 0; i < int(e.recentCount); i++ {
			e.recentTimes[i] = e.recentLastAt
		}
	}
	e.dialLatencyEWMA, e.lastDialAt = record.DialLatencyEWMA, record.LastDialAt
	e.circuitFailures, e.recovering = record.CircuitFailures, record.Recovering
	e.timeline = make([]TimelineEvent, 0, maxTimelineSize)
	start := 0
	if len(record.Timeline) > maxTimelineSize {
		start = len(record.Timeline) - maxTimelineSize
	}
	for _, event := range record.Timeline[start:] {
		e.timeline = append(e.timeline, TimelineEvent{
			Time: event.Time, Success: event.Success,
			LatencyMs: event.LatencyMS, Error: event.Error,
		})
	}
}

func (e *entry) stateRecordLocked() state.NodeRecord {
	timeline := make([]state.TimelineEvent, 0, len(e.timeline))
	for _, event := range e.timeline {
		timeline = append(timeline, state.TimelineEvent{
			Time: event.Time, Success: event.Success,
			LatencyMS: event.LatencyMs, Error: event.Error,
		})
	}
	return state.NodeRecord{
		ID: e.info.ID, Name: e.info.Name, URI: e.info.URI,
		RouteFingerprint: e.info.RouteFingerprint,
		Source:           e.info.Source, SubscriptionURL: e.info.SubscriptionURL,
		Port: e.info.Port, Username: e.info.Username, Password: e.info.Password,
		Disabled: e.suppressed, Order: e.info.Order, Active: true,
		IP: e.ip, Region: e.region, Country: e.country,
		FailureCount: e.failure, SuccessCount: e.success,
		RecentMask: e.recentMask, RecentCount: e.recentCount, RecentLastAt: e.recentLastAt,
		RecentTimes:     append([]time.Time(nil), e.recentTimes[:e.recentCount]...),
		DialLatencyEWMA: e.dialLatencyEWMA, LastDialAt: e.lastDialAt,
		CircuitFailures: e.circuitFailures, Recovering: e.recovering,
		ConsecutiveFails: e.consecutiveFails,
		Blacklisted:      e.blacklist, BlacklistedUntil: e.until,
		LastError: e.lastError, LastFailure: e.lastFail, LastSuccess: e.lastOK,
		LastProbedAt:     e.lastProbedAt,
		LastProbeLatency: e.lastProbe, InitialCheckDone: e.initialCheckDone,
		Available: e.available, Timeline: timeline, LastSeen: time.Now().UTC(),
	}
}

func (e *entry) persistLocked(critical bool) {
	if e.store == nil || e.info.ID == "" {
		return
	}
	record := e.stateRecordLocked()
	if critical {
		if err := e.store.SaveNodeNow(record); err != nil {
			fmt.Printf("状态：保存节点 %s 失败: %v\n", e.info.Tag, err)
		}
		return
	}
	e.store.QueueNode(record)
}

func (e *entry) currentAvailabilityEpoch() uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.availabilityEpoch
}

func (e *entry) applyProbeResult(result ProbeResult, err error, availabilityEpoch uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.persistLocked(false) // 探测结果异步持久化，避免阻塞探测协程
	e.initialCheckDone = true
	e.lastProbedAt = time.Now()
	e.applyProbeProgressLocked(result)

	// generate_204 是唯一的健康判据：它成功，节点就可用；Trace 只负责出口位置，
	// 失败不再让节点变成「异常」。
	healthy := err == nil && result.ConnectivityOK
	// Probes performed during a blacklist may refresh latency and exit metadata,
	// but they must never make the node routable or clear the blacklist. Only
	// expiry or a manual release can do that, followed by a fresh full probe.
	if availabilityEpoch != e.availabilityEpoch {
		return
	}
	e.available = healthy && !e.blacklist
	if healthy {
		e.lastOK = time.Now()
		e.lastError = ""
		return
	}

	e.lastFail = time.Now()
	if err != nil {
		e.lastError = err.Error()
	} else {
		// Defensive fallback for custom probe functions returning an incomplete
		// result without an error.
		e.lastError = "探测不完整：generate_204 没有返回成功结果"
	}
}

// applyTraceResult records a standalone Trace run (manual button or the
// conditional refresh inside a probe). It only touches the exit location:
// availability, latency and blacklist state are owned by generate_204.
func (e *entry) applyTraceResult(result ProbeResult, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.persistLocked(false)

	if result.TraceOK {
		if result.IP != "" {
			e.ip = result.IP
		}
		if result.Region != "" {
			e.region = result.Region
		}
		if result.Country != "" {
			e.country = result.Country
		}
		e.lastTraceAt = time.Now()
		e.lastTraceError = ""
		return
	}
	if result.TraceError == "" && err != nil {
		result.TraceError = err.Error()
	}
	if result.TraceError != "" {
		e.lastTraceError = result.TraceError
	}
}

func (e *entry) applyProbeProgress(result ProbeResult) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.applyProbeProgressLocked(result)
	e.persistLocked(false)
}

func (e *entry) applyProbeProgressLocked(result ProbeResult) {
	// 两个子探测各自拥有自己的数据，且只影响自己的下游：
	//   generate_204 → 状态（available / lastError）与延迟
	//   Trace        → 出口 IP / Region / Country
	//
	// 连通性失败就把延迟清空，使 e.lastProbe 始终等于「最近一次连通性成功测得的延迟」；
	// snapshot() 再按健康度决定是否对外暴露（见 healthyLocked）。
	if result.ConnectivityOK {
		e.lastProbe = result.Latency
	} else {
		e.lastProbe = 0
	}
	if result.ConnectivityError != "" {
		e.initialCheckDone = true
		e.available = false
		e.lastFail = time.Now()
		e.lastError = "generate_204 探测失败: " + result.ConnectivityError
	}
}

func (e *entry) recordFailure(err error, consecutive int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.persistLocked(false)
	errStr := err.Error()
	e.failure++
	e.consecutiveFails = consecutive
	e.lastError = errStr
	e.lastFail = time.Now()
	e.pushRecentLocked(false)
	e.appendTimelineLocked(false, 0, errStr)
}

func (e *entry) recordSuccess(latency time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.persistLocked(false)
	e.success++
	e.consecutiveFails = 0
	e.lastOK = time.Now()
	e.pushRecentLocked(true)
	if latency > 0 {
		if e.dialLatencyEWMA <= 0 || time.Since(e.lastDialAt) >= successrate.DefaultHalfLife {
			e.dialLatencyEWMA = latency
		} else {
			e.dialLatencyEWMA = time.Duration(0.8*float64(e.dialLatencyEWMA) + 0.2*float64(latency))
		}
		e.lastDialAt = time.Now()
	}
	e.appendTimelineLocked(true, latency.Milliseconds(), "")
}

// successWindowSize is the number of recent dial outcomes kept per node. 64 fits
// in one word, so the whole window costs 8 bytes and popcount stays O(1).
const successWindowSize = successrate.WindowLimit

// pushRecentLocked shifts one dial outcome into the sliding window. The window
// is what the success scheduler reads: cumulative counters can never recover
// from an old bad patch, while this one forgets by construction.
func (e *entry) pushRecentLocked(ok bool) {
	copy(e.recentTimes[1:], e.recentTimes[:successWindowSize-1])
	e.recentTimes[0] = time.Now()
	e.recentMask <<= 1
	if ok {
		e.recentMask |= 1
	}
	if int(e.recentCount) < successWindowSize {
		e.recentCount++
	}
	e.recentLastAt = time.Now()
}

// synthesizeRecentWindow rebuilds a window from the cumulative counters. It is
// only used when loading a record written before the window existed, so an
// upgrade does not reset every node's scheduling history to "no data".
func synthesizeRecentWindow(successes, attempts int) (uint64, uint8) {
	if attempts < 0 {
		attempts = 0
	}
	if successes < 0 {
		successes = 0
	}
	if successes > attempts {
		successes = attempts
	}
	if attempts > successWindowSize {
		// Keep the ratio when the history is longer than the window can hold.
		successes = successes * successWindowSize / attempts
		attempts = successWindowSize
	}
	if successes >= successWindowSize {
		return ^uint64(0), successWindowSize
	}
	return (uint64(1) << uint(successes)) - 1, uint8(attempts)
}

// latestOf returns the later of two timestamps.
func latestOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (e *entry) appendTimelineLocked(success bool, latencyMs int64, errStr string) {
	evt := TimelineEvent{
		Time:      time.Now(),
		Success:   success,
		LatencyMs: latencyMs,
		Error:     errStr,
	}
	if len(e.timeline) >= maxTimelineSize {
		copy(e.timeline, e.timeline[1:])
		e.timeline[len(e.timeline)-1] = evt
	} else {
		e.timeline = append(e.timeline, evt)
	}
}

func (e *entry) blacklistUntil(until time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.persistLocked(true)
	e.availabilityEpoch++
	e.blacklist = true
	e.until = until
	e.consecutiveFails = 0
	e.available = false
}

func (e *entry) clearBlacklist() {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.persistLocked(true)
	e.availabilityEpoch++
	e.blacklist = false
	e.until = time.Time{}
	e.consecutiveFails = 0
	e.available = false
}

// setQuarantined mirrors the project's manual quarantine state onto the entry.
//
// Probe-derived health is intentionally left untouched: a node in the black
// room keeps being probed so the operator can still see whether it recovered
// before releasing it. Routing exclusion and status display read the flag
// directly, so no availability epoch is bumped here either.
func (e *entry) setQuarantined(quarantined bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.quarantined == quarantined {
		return
	}
	e.quarantined = quarantined
	e.persistLocked(true)
}

func (e *entry) incActive() {
	e.active.Add(1)
}

func (e *entry) decActive() {
	e.active.Add(-1)
}

func (e *entry) setProbe(fn probeFunc) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.probe = fn
}

func (e *entry) setTraceProbe(fn traceFunc) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.trace = fn
}

func (e *entry) setRelease(fn releaseFunc) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.release = fn
}

// RecordFailure updates failure counters and the pool's consecutive failure count.
func (h *EntryHandle) RecordFailure(err error, consecutive int) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.recordFailure(err, consecutive)
}

// RecordSuccess updates the last success timestamp.
func (h *EntryHandle) RecordSuccess(latency ...time.Duration) {
	if h == nil || h.ref == nil {
		return
	}
	var elapsed time.Duration
	if len(latency) > 0 {
		elapsed = latency[0]
	}
	h.ref.recordSuccess(elapsed)
}

// Blacklist marks the node unavailable until the given deadline.
func (h *EntryHandle) Blacklist(until time.Time) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.blacklistUntil(until)
}

// ClearBlacklist removes the blacklist flag and keeps the node unavailable
// until the release-triggered full probe completes successfully.
func (h *EntryHandle) ClearBlacklist() {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.clearBlacklist()
}

func (h *EntryHandle) RestoredPoolState() (consecutive int, blacklisted bool, until time.Time) {
	if h == nil || h.ref == nil {
		return 0, false, time.Time{}
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	return h.ref.consecutiveFails, h.ref.blacklist, h.ref.until
}

// TrafficCounter captures the attribution for a new proxy connection.
func (h *EntryHandle) TrafficCounter() *state.UsageCounter {
	if h == nil || h.ref == nil {
		return nil
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	return h.ref.usage
}

func (m *Manager) TrafficUsage() state.UsageTotals {
	return m.usage.Totals()
}

// IncActive increments the active connection counter.
func (h *EntryHandle) IncActive() {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.incActive()
}

// DecActive decrements the active connection counter.
func (h *EntryHandle) DecActive() {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.decActive()
}

// SetProbe assigns a probe function. The probe reports each completed sub-check
// so successful partial data is persisted even if the overall deadline expires.
func (h *EntryHandle) SetProbe(fn func(ctx context.Context, report func(ProbeResult)) (ProbeResult, error)) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.setProbe(fn)
}

// SetTraceProbe assigns the exit-location (Trace) probe. It is invoked on
// demand — by the manual Trace action and by probes that still lack a location —
// never as part of the health check.
func (h *EntryHandle) SetTraceProbe(fn func(ctx context.Context) (ProbeResult, error)) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.setTraceProbe(fn)
}

// NeedsLocation reports whether the node still lacks exit IP / region data, i.e.
// whether the next probe has to spend a Trace request on it.
func (h *EntryHandle) NeedsLocation() bool {
	if h == nil || h.ref == nil {
		return true
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	return strings.TrimSpace(h.ref.ip) == "" || strings.TrimSpace(h.ref.region) == ""
}

// SetRelease assigns a release function.
func (h *EntryHandle) SetRelease(fn func()) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.setRelease(fn)
}

// SetBlacklistFn assigns a manual blacklist function.
func (h *EntryHandle) SetBlacklistFn(fn func(time.Duration)) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.mu.Lock()
	h.ref.blacklistFn = fn
	h.ref.mu.Unlock()
}

// MarkInitialCheckDone marks the initial health check as completed.
func (h *EntryHandle) MarkInitialCheckDone(available bool) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.mu.Lock()
	h.ref.initialCheckDone = true
	h.ref.available = available
	h.ref.persistLocked(false)
	h.ref.mu.Unlock()
}

// MarkAvailable updates the availability status.
func (h *EntryHandle) MarkAvailable(available bool) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.mu.Lock()
	h.ref.available = available
	h.ref.persistLocked(false)
	h.ref.mu.Unlock()
}

func (h *EntryHandle) Suppressed() bool {
	if h == nil || h.ref == nil {
		return false
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	return h.ref.suppressed
}

// Quarantined reports whether the node is held in the project's manual
// quarantine ("小黑屋"). The pool uses it to keep the node out of routing until
// it is manually released.
func (h *EntryHandle) Quarantined() bool {
	if h == nil || h.ref == nil {
		return false
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	return h.ref.quarantined
}

// Healthy reports whether the node has completed a probe and the generate_204
// connectivity check succeeded. The exit-location Trace check is deliberately
// excluded: it is refreshed on demand and never gates availability. Blacklist
// eligibility is maintained by the pool's shared state and is checked separately
// during member selection, and the manual quarantine flag is checked separately
// as well.
func (h *EntryHandle) Healthy() bool {
	if h == nil || h.ref == nil {
		return false
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	return h.ref.initialCheckDone && h.ref.available && !h.ref.suppressed
}

// SuccessRate returns the client-request success ratio in [0,1] and whether
// any request has been recorded. Nodes without traffic report ok=false so the
// scheduler can treat them as "no rate data" instead of 0%.
func (h *EntryHandle) SuccessRate() (float64, bool) {
	if h == nil || h.ref == nil {
		return 0, false
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	calls := h.ref.success + int64(h.ref.failure)
	if calls <= 0 {
		return 0, false
	}
	return float64(h.ref.success) / float64(calls), true
}

// RecentWindow returns the sliding window of recent client dial outcomes:
// successes and attempts among the newest `limit` attempts (limit <= 0 means
// the whole window), plus the time of the most recent attempt — zero when the
// node has never been dialled in this window. The scheduler prefers this over
// SuccessRate because a cumulative ratio cannot recover from an old bad patch
// and gives a single lucky dial the same standing as hundreds of good ones.
func (h *EntryHandle) RecentWindow(limit int) (successes, attempts int, last time.Time) {
	if h == nil || h.ref == nil {
		return 0, 0, time.Time{}
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	successes, attempts = successrate.Window(h.ref.recentMask, int(h.ref.recentCount), limit)
	return successes, attempts, h.ref.recentLastAt
}

// LastLatency returns the last measured probe latency.
// Returns 0 if no measurement is available yet.
func (h *EntryHandle) LastLatency() time.Duration {
	if h == nil || h.ref == nil {
		return 0
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	if !h.ref.available {
		return 0
	}
	return h.ref.lastProbe
}

// WeightedWindow is shared by the live scheduler and monitoring snapshots.
func (h *EntryHandle) WeightedWindow(limit int, halfLife time.Duration, now time.Time) (float64, float64) {
	if h == nil || h.ref == nil {
		return 0, 0
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	return successrate.WeightedWindow(h.ref.recentMask, int(h.ref.recentCount), limit, h.ref.recentTimes[:], h.ref.recentLastAt, now, halfLife)
}

func (h *EntryHandle) DialLatency(now time.Time) time.Duration {
	if h == nil || h.ref == nil {
		return 0
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	if now.Sub(h.ref.lastDialAt) >= successrate.DefaultHalfLife {
		return 0
	}
	return h.ref.dialLatencyEWMA
}

func (h *EntryHandle) CircuitState() (int, bool) {
	if h == nil || h.ref == nil {
		return 0, false
	}
	h.ref.mu.RLock()
	defer h.ref.mu.RUnlock()
	return h.ref.circuitFailures, h.ref.recovering
}

func (h *EntryHandle) SetCircuitState(failures int, recovering bool, consecutive int) {
	if h == nil || h.ref == nil {
		return
	}
	h.ref.mu.Lock()
	defer h.ref.mu.Unlock()
	h.ref.circuitFailures, h.ref.recovering = failures, recovering
	h.ref.consecutiveFails = consecutive
	h.ref.persistLocked(false)
}

// HasCatalogProbes reports whether project membership affects catalog probes.
func (m *Manager) HasCatalogProbes() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.catalogProbes != nil
}

// TagForRoute finds the active member without copying every node's monitoring history.
func (m *Manager) TagForRoute(id, preferred, fingerprint string) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	matches := func(e *entry) bool {
		return e != nil && e.info.ID == id && e.info.RouteFingerprint == fingerprint
	}
	if matches(m.nodes[preferred]) {
		return preferred
	}
	for tag, e := range m.nodes {
		if matches(e) {
			return tag
		}
	}
	return ""
}
