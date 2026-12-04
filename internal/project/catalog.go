package project

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"Proxy2API/internal/boxmgr"
	"Proxy2API/internal/config"
	"Proxy2API/internal/monitor"
	"Proxy2API/internal/state"
	"Proxy2API/internal/subscription"
)

const sharedCatalogID = "__shared_catalog__"

// CatalogRuntime makes the shared node/subscription catalog independently
// operable. Subscription schedules persist here; automatic node probes remain disabled.
type CatalogRuntime struct {
	parentCtx        context.Context
	sharedCfg        *config.Config
	sharedMu         *sync.RWMutex
	syncShared       func() error
	probeCoordinator *monitor.ProbeCoordinator
	catalogProbes    func() monitor.CatalogProbeResolver

	lifecycleMu      sync.Mutex
	mu               sync.RWMutex
	cfg              *config.Config
	boxMgr           *boxmgr.Manager
	subMgr           *subscription.Manager
	stateStore       *state.Store
	fetchCoordinator *subscription.FetchCoordinator
	subView          monitor.SubscriptionRefresher
	cancel           context.CancelFunc
	// systemProxyURL resolves the workspace-wide proxy from the system
	// settings. The catalog has no project, so this is the only proxy a global
	// subscription update may fall back to.
	systemProxyURL func() string
	// globalProbeTarget resolves the workspace-wide latency target so the global
	// directory probes nodes exactly like the projects do.
	globalProbeTarget func() string
}

type CatalogOption func(*CatalogRuntime)

func WithCatalogProbeCoordinator(coordinator *monitor.ProbeCoordinator) CatalogOption {
	return func(r *CatalogRuntime) { r.probeCoordinator = coordinator }
}

func WithCatalogFetchCoordinator(coordinator *subscription.FetchCoordinator) CatalogOption {
	return func(r *CatalogRuntime) { r.fetchCoordinator = coordinator }
}

func WithCatalogSystemProxyURL(provider func() string) CatalogOption {
	return func(r *CatalogRuntime) { r.systemProxyURL = provider }
}

func WithCatalogGlobalProbeTarget(provider func() string) CatalogOption {
	return func(r *CatalogRuntime) { r.globalProbeTarget = provider }
}

func NewCatalogRuntime(parent context.Context, shared *config.Config, sharedMu *sync.RWMutex, syncShared func() error, opts ...CatalogOption) *CatalogRuntime {
	if parent == nil {
		parent = context.Background()
	}
	runtime := &CatalogRuntime{parentCtx: parent, sharedCfg: shared, sharedMu: sharedMu, syncShared: syncShared}
	for _, opt := range opts {
		if opt != nil {
			opt(runtime)
		}
	}
	return runtime
}

func (r *CatalogRuntime) Start() error {
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	r.mu.RLock()
	alreadyRunning := r.boxMgr != nil
	r.mu.RUnlock()
	if alreadyRunning {
		return nil
	}
	if r.sharedCfg == nil {
		return errors.New("共享目录未初始化")
	}

	cfg := r.catalogConfig()
	ctx, cancel := context.WithCancel(r.parentCtx)
	monitorCfg := monitor.Config{
		Enabled:          false,
		ProbeTarget:      cfg.ProbeTargetOrDefault(),
		ProbeInterval:    cfg.ProbeIntervalOrDefault(),
		ProbeTimeout:     cfg.ProbeTimeoutOrDefault(),
		ProbeConcurrency: cfg.ProbeConcurrencyOrDefault(),
		ProbeCoordinator: r.probeCoordinator,
		ProbeOwner:       sharedCatalogID,
		CatalogProbes:    r.catalogProbes,
		SkipCertVerify:   cfg.SkipCertVerify,
	}
	boxMgr := boxmgr.New(
		cfg,
		monitorCfg,
		boxmgr.WithSharedConfig(r.sharedCfg, r.sharedMu),
		boxmgr.WithAutomaticHealthChecks(false),
	)
	if err := boxMgr.Start(ctx); err != nil {
		_ = boxMgr.Close()
		log.Printf("[共享目录] 探测运行时不可用，增删改查服务仍保持在线: %v", err)
		fallback := *cfg
		fallback.Nodes = nil
		boxMgr = boxmgr.New(
			&fallback,
			monitorCfg,
			boxmgr.WithSharedConfig(r.sharedCfg, r.sharedMu),
			boxmgr.WithAutomaticHealthChecks(false),
		)
		if fallbackErr := boxMgr.Start(ctx); fallbackErr != nil {
			cancel()
			_ = boxMgr.Close()
			return fmt.Errorf("启动共享目录管理运行时: %w", errors.Join(err, fallbackErr))
		}
		cfg = &fallback
	}
	store, err := state.Open(cfg.FilePath())
	if err != nil {
		cancel()
		_ = boxMgr.Close()
		return err
	}
	subMgr := subscription.New(cfg, boxMgr,
		subscription.WithStateStore(store),
		subscription.WithRefreshObserver(r.syncShared),
		subscription.WithFetchCoordinator(r.fetchCoordinator),
		subscription.WithFetchOwner(sharedCatalogID),
		subscription.WithSystemProxyURL(r.systemProxyURL))
	subMgr.RestoreSharedFetches()
	subMgr.Start()
	view := monitor.SubscriptionRefresher(subMgr)
	if r.syncShared != nil || r.sharedCfg != nil {
		view = &catalogSubscriptionRefresher{
			inner:          subMgr,
			syncShared:     r.syncShared,
			syncPauseState: func() { r.syncCatalogPauseState(subMgr) },
		}
	}

	r.mu.Lock()
	r.cfg = cfg
	r.boxMgr = boxMgr
	r.subMgr = subMgr
	r.stateStore = store
	r.subView = view
	r.cancel = cancel
	r.mu.Unlock()
	return nil
}

func (r *CatalogRuntime) Stop() error {
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	r.mu.Lock()
	boxMgr := r.boxMgr
	subMgr := r.subMgr
	store := r.stateStore
	r.stateStore = nil
	cancel := r.cancel
	r.cfg = nil
	r.boxMgr = nil
	r.subMgr = nil
	r.subView = nil
	r.cancel = nil
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if subMgr != nil {
		subMgr.Stop()
	}
	var closeErr error
	if store != nil {
		closeErr = store.Close()
	}
	if boxMgr != nil {
		closeErr = errors.Join(closeErr, boxMgr.Close())
	}
	return closeErr
}

func (r *CatalogRuntime) ReloadFromShared() error {
	r.mu.RLock()
	boxMgr := r.boxMgr
	cfg := r.cfg
	subMgr := r.subMgr
	r.mu.RUnlock()
	if boxMgr == nil || cfg == nil {
		return r.Start()
	}
	next := r.catalogConfig()
	if err := boxMgr.ReloadWithPortMap(next, boxMgr.CurrentPortMap()); err != nil {
		return err
	}
	if subMgr != nil {
		// The manager runs on a snapshot of shared.yaml, so it cannot see a
		// pause the API wrote straight onto the shared config. Push the current
		// close lists and schedules first so later refreshes honour the latest decision.
		r.syncCatalogPauseState(subMgr)
		subMgr.UpdateConfig(next.Subscriptions, false, next.SubscriptionRefresh.Interval)
	}
	r.mu.Lock()
	r.cfg = next
	r.mu.Unlock()
	return nil
}

// ReloadIfRunning updates an already-open catalog without turning a shared
// config change into an implicit catalog startup.
func (r *CatalogRuntime) ReloadIfRunning() error {
	r.mu.RLock()
	running := r.boxMgr != nil
	r.mu.RUnlock()
	if !running {
		return nil
	}
	return r.ReloadFromShared()
}

// A project route edit only changes the catalog's probe paths. Reload its
// active node snapshot without opening any proxy listeners.
func (r *CatalogRuntime) reloadUpstreamRoutes(ctx context.Context) error {
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	r.mu.RLock()
	manager := r.boxMgr
	r.mu.RUnlock()
	if manager == nil {
		return nil
	}
	return manager.TriggerReload(ctx)
}

// Only a catalog with project-specific probe paths needs rebuilding when the
// set of projects or their source membership changes.
func (r *CatalogRuntime) reloadProjectProbes() error {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	manager := r.boxMgr
	r.mu.RUnlock()
	if manager != nil {
		if m := manager.MonitorManager(); m != nil && m.HasCatalogProbes() {
			return r.ReloadIfRunning()
		}
	}
	return nil
}

// syncCatalogPauseState copies the shared close lists onto the subscription
// manager's snapshot so refreshes honour the operator's latest decision.
func (r *CatalogRuntime) syncCatalogPauseState(subMgr *subscription.Manager) {
	if subMgr == nil {
		return
	}
	manual, auto := r.sharedPauseState()
	if r.sharedMu != nil {
		r.sharedMu.RLock()
	}
	settings := config.CloneSubscriptionUpdates(r.sharedCfg.SubscriptionUpdates)
	if r.sharedMu != nil {
		r.sharedMu.RUnlock()
	}
	subMgr.UpdateSchedules(settings)
	subMgr.SyncPauseState(manual, auto)
}

// sharedPauseState returns the close lists currently held by the shared config.
func (r *CatalogRuntime) sharedPauseState() (manual, auto []string) {
	if r.sharedMu != nil {
		r.sharedMu.RLock()
		defer r.sharedMu.RUnlock()
	}
	if r.sharedCfg == nil {
		return nil, nil
	}
	return append([]string(nil), r.sharedCfg.DisabledSubscriptions...),
		append([]string(nil), r.sharedCfg.AutoDisabledSubscriptions...)
}

func (r *CatalogRuntime) Binding() (monitor.ProjectBinding, error) {
	if err := r.Start(); err != nil {
		return monitor.ProjectBinding{}, err
	}
	r.mu.RLock()
	boxMgr := r.boxMgr
	subView := r.subView
	r.mu.RUnlock()
	if boxMgr == nil || boxMgr.MonitorManager() == nil {
		return monitor.ProjectBinding{}, errors.New("共享目录运行时未就绪")
	}
	return monitor.ProjectBinding{
		ID:                    sharedCatalogID,
		Name:                  "全局目录",
		CatalogOnly:           true,
		Config:                boxMgr.CurrentConfig(),
		SharedConfig:          r.sharedCfg,
		SharedConfigMu:        r.sharedMu,
		Monitor:               boxMgr.MonitorManager(),
		NodeManager:           boxMgr,
		SubscriptionRefresher: subView,
		LogBuffer:             monitor.SharedLogBuffer,
	}, nil
}

func (r *CatalogRuntime) catalogConfig() *config.Config {
	if r.sharedMu != nil {
		r.sharedMu.RLock()
		defer r.sharedMu.RUnlock()
	}
	cloned := *r.sharedCfg
	cloned.Nodes = append([]config.NodeConfig(nil), r.sharedCfg.Nodes...)
	cloned.Subscriptions = append([]string(nil), r.sharedCfg.Subscriptions...)
	cloned.SubscriptionUpdates = config.CloneSubscriptionUpdates(r.sharedCfg.SubscriptionUpdates)
	cloned.DisabledSubscriptions = append([]string(nil), r.sharedCfg.DisabledSubscriptions...)
	cloned.Mode = "pool"
	cloned.ProbeOnly = true
	cloned.Listener = config.ListenerConfig{}
	cloned.Sticky.Enabled = false
	cloned.Sticky.FixedNode = ""
	cloned.ClashAPIPort = 0
	cloned.SubscriptionRefresh.Enabled = false
	if cloned.SubscriptionRefresh.Interval <= 0 {
		cloned.SubscriptionRefresh.Interval = time.Hour
	}
	if r.globalProbeTarget != nil {
		if target := strings.TrimSpace(r.globalProbeTarget()); target != "" {
			cloned.Probe.Target = target
		}
	}
	disabled := false
	cloned.Management.Enabled = &disabled
	return &cloned
}

type catalogSubscriptionRefresher struct {
	inner          monitor.SubscriptionRefresher
	syncShared     func() error
	syncPauseState func()
}

// prepare aligns the manager's snapshot with the shared close lists before a
// mutation that ends in a SaveSettings call.
func (r *catalogSubscriptionRefresher) prepare() {
	if r.syncPauseState != nil {
		r.syncPauseState()
	}
}

func (r *catalogSubscriptionRefresher) sync(err error) error {
	if r.syncShared == nil {
		return err
	}
	return errors.Join(err, r.syncShared())
}

func (r *catalogSubscriptionRefresher) UpdateSchedules(settings map[string]config.SubscriptionUpdateConfig) {
	r.inner.UpdateSchedules(settings)
}

func (r *catalogSubscriptionRefresher) RefreshNow() error {
	r.prepare()
	return r.sync(r.inner.RefreshNow())
}
func (r *catalogSubscriptionRefresher) Status() monitor.SubscriptionStatus {
	return r.inner.Status()
}
func (r *catalogSubscriptionRefresher) Subscriptions() []monitor.SubscriptionInfo {
	return r.inner.Subscriptions()
}
func (r *catalogSubscriptionRefresher) UpdateConfig(urls []string, enabled bool, interval time.Duration) {
	r.prepare()
	r.inner.UpdateConfig(urls, enabled, interval)
	if r.syncShared != nil {
		_ = r.syncShared()
	}
}
func (r *catalogSubscriptionRefresher) UpdateConfigAndRefresh(urls []string, enabled bool, interval time.Duration) error {
	r.prepare()
	return r.sync(r.inner.UpdateConfigAndRefresh(urls, enabled, interval))
}
func (r *catalogSubscriptionRefresher) UpdateConfigAndRefreshSelected(urls []string, enabled bool, interval time.Duration, refreshURLs []string) error {
	r.prepare()
	return r.sync(r.inner.UpdateConfigAndRefreshSelected(urls, enabled, interval, refreshURLs))
}
func (r *catalogSubscriptionRefresher) SetSubscriptionEnabled(rawURL string, enabled bool) error {
	r.prepare()
	return r.sync(r.inner.SetSubscriptionEnabled(rawURL, enabled))
}
func (r *catalogSubscriptionRefresher) EnableBlockReason(rawURL string) string {
	return r.inner.EnableBlockReason(rawURL)
}
