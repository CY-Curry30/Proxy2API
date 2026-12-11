package subscription

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"Proxy2API/internal/boxmgr"
	"Proxy2API/internal/config"
	"Proxy2API/internal/monitor"
	"Proxy2API/internal/state"
)

// Logger defines logging interface.
type Logger interface {
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}

// Option configures the Manager.
type Option func(*Manager)

func WithRefreshObserver(observer func() error) Option {
	return func(m *Manager) { m.refreshObserver = observer }
}

// WithLogger sets a custom logger.
func WithLogger(l Logger) Option {
	return func(m *Manager) { m.logger = l }
}

func WithStateStore(store *state.Store) Option {
	return func(m *Manager) { m.stateStore = store }
}

// WithScheduledRefresh is used by the shared catalog, which owns the timer.
func WithScheduledRefresh() Option {
	return func(m *Manager) { m.scheduledRefresh = true }
}

// WithFetchCoordinator connects the catalog and project subscription managers.
func WithFetchCoordinator(coordinator *FetchCoordinator) Option {
	return func(m *Manager) { m.fetchCoordinator = coordinator }
}

func WithFetchOwner(owner string) Option {
	return func(m *Manager) { m.fetchOwner = owner }
}

// WithSystemProxyURL registers a provider for the workspace-wide proxy from the
// system settings. It is consulted only after the direct fetch and the
// project's own proxy entry have both failed.
func WithSystemProxyURL(provider func() string) Option {
	return func(m *Manager) { m.systemProxyURL = provider }
}

// WithProjectProxyURL registers a provider for the proxy entry owned by the
// project this manager belongs to (its own listener). The shared catalog passes
// none, because it has no project to borrow a proxy from.
func WithProjectProxyURL(provider func() string) Option {
	return func(m *Manager) { m.projectProxyURL = provider }
}

// Manager manages a subscription cache and applies refreshes to its node pool.
type Manager struct {
	mu sync.RWMutex

	baseCfg    *config.Config
	boxMgr     *boxmgr.Manager
	logger     Logger
	httpClient *http.Client // Custom HTTP client with connection pooling

	status           monitor.SubscriptionStatus
	ctx              context.Context
	cancel           context.CancelFunc
	refreshMu        sync.Mutex // serializes refreshes and subscription config changes
	loopMu           sync.Mutex
	loopWG           sync.WaitGroup
	started          bool
	scheduledRefresh bool
	scheduleChanged  chan struct{}
	scheduleBase     map[string]time.Time // Catalog only. Project successes can advance the schedule independently of catalog data.
	items            map[string]monitor.SubscriptionInfo
	nodeCache        map[string][]config.NodeConfig
	stateStore       *state.Store
	refreshObserver  func() error
	fetchCoordinator *FetchCoordinator
	fetchOwner       string
	unsubscribeFetch func()

	// Proxy providers used by the fetch fallback chain. Both are read on every
	// refresh so a settings change takes effect without restarting the project.
	systemProxyURL  func() string
	projectProxyURL func() string

	// Track nodes.txt content hash to detect modifications
	lastSubHash      string    // Hash of nodes.txt content after last subscription refresh
	lastNodesModTime time.Time // Last known modification time of nodes.txt
}

const (
	maxSubscriptionBodySize = 10 * 1024 * 1024
)

// New creates a SubscriptionManager.
func New(cfg *config.Config, boxMgr *boxmgr.Manager, opts ...Option) *Manager {
	ctx, cancel := context.WithCancel(context.Background())

	// Create optimized HTTP client with connection pooling
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
	}

	httpClient := &http.Client{
		Transport: transport,
		Timeout:   60 * time.Second, // Overall timeout
	}

	m := &Manager{
		baseCfg:         cfg,
		boxMgr:          boxMgr,
		ctx:             ctx,
		cancel:          cancel,
		scheduleChanged: make(chan struct{}, 1),
		httpClient:      httpClient,
		items:           make(map[string]monitor.SubscriptionInfo),
		nodeCache:       make(map[string][]config.NodeConfig),
	}
	m.reconcileSubscriptionStateLocked(cfg.Subscriptions)
	for _, opt := range opts {
		opt(m)
	}
	if m.scheduledRefresh {
		m.scheduleBase = make(map[string]time.Time)
	}
	if m.logger == nil {
		m.logger = defaultLogger{}
	}
	m.loadNodeCache()
	m.seedNodeCacheFromConfig()
	m.restorePersistentState()
	m.reconcileSchedulesLocked(time.Now())
	return m
}

func (m *Manager) restorePersistentState() {
	if m.stateStore == nil {
		return
	}
	stored, found, err := m.stateStore.LoadSubscriptionState()
	if err != nil {
		m.logger.Warnf("恢复订阅状态失败: %v", err)
		return
	}
	if !found {
		return
	}
	configured := make(map[string]struct{}, len(m.baseCfg.Subscriptions))
	for _, rawURL := range m.baseCfg.Subscriptions {
		configured[rawURL] = struct{}{}
	}
	// Re-apply a close performed by the traffic/expiry rule in an earlier run.
	// It is recorded as a rule-driven close, not as an operator pause, so a
	// later refresh can reopen the subscription once its traffic is renewed.
	for _, item := range stored.Items {
		if _, ok := configured[item.URL]; !ok {
			continue
		}
		if item.Status != "expired" && item.Status != "quota_exhausted" {
			continue
		}
		m.baseCfg.SetSubscriptionAutoDisabled(item.URL, true)
	}
	m.status.LastRefresh = stored.LastRefresh
	m.status.NextRefresh = stored.NextRefresh
	m.status.NodeCount = stored.NodeCount
	m.status.LastError = stored.LastError
	m.status.RefreshCount = stored.RefreshCount
	for _, item := range stored.Items {
		if _, ok := configured[item.URL]; !ok {
			continue
		}
		enabled := m.baseCfg.SubscriptionEnabled(item.URL)
		status := item.Status
		included := item.Included
		if !enabled {
			// A subscription that was closed because its traffic ran out or it
			// expired keeps that lifecycle state, so the panel can explain why
			// the toggle is unavailable instead of showing a generic pause.
			if status != "expired" && status != "quota_exhausted" {
				status = "disabled"
			}
			included = false
		} else if status == "disabled" {
			status = "pending"
		}
		if item.LastSuccess.IsZero() && item.LastError == "" && item.Status != "pending" {
			item.LastSuccess = item.LastRefresh
		}
		if m.scheduledRefresh {
			m.scheduleBase[item.URL] = restoredScheduleBase(item)
		}
		m.items[item.URL] = monitor.SubscriptionInfo{
			ID: item.ID, URL: item.URL, Name: item.Name, Status: status,
			NodeCount: item.NodeCount, Included: included, Enabled: enabled,
			UploadBytes: item.UploadBytes, DownloadBytes: item.DownloadBytes,
			UsedBytes: item.UsedBytes, TotalBytes: item.TotalBytes,
			RemainingBytes: item.RemainingBytes, ExpiresAt: item.ExpiresAt,
			LastRefresh: item.LastRefresh, LastSuccess: item.LastSuccess, LastError: item.LastError,
			AutoUpdate: item.AutoUpdate, RefreshInterval: item.RefreshInterval, NextRefresh: item.NextRefresh,
			FetchChannel: item.FetchChannel,
		}
	}
	for rawURL, definitions := range stored.NodeCache {
		if _, ok := configured[rawURL]; !ok {
			continue
		}
		// A recovered runtime catalog was committed only after sing-box started,
		// so its per-URL nodes are newer than a possibly interrupted subscription
		// snapshot. Paused URLs have no active catalog entries and still restore
		// from the subscription snapshot below.
		if m.baseCfg.RecoveredSubscriptionURL(rawURL) && m.baseCfg.SubscriptionEnabled(rawURL) {
			continue
		}
		nodes := make([]config.NodeConfig, 0, len(definitions))
		for _, definition := range definitions {
			nodes = append(nodes, config.NodeConfig{
				StateKey: definition.ID,
				Name:     definition.Name, URI: definition.URI, Port: definition.Port,
				Username: definition.Username, Password: definition.Password,
				Source: config.NodeSourceSubscription, SubscriptionURL: rawURL,
				Disabled: definition.Disabled,
			})
		}
		m.nodeCache[rawURL] = nodes
	}
	m.reconcileSubscriptionStateLocked(m.baseCfg.Subscriptions)
}

func (m *Manager) persistentState() state.SubscriptionState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := state.SubscriptionState{
		LastRefresh: m.status.LastRefresh, NextRefresh: m.status.NextRefresh,
		NodeCount: m.status.NodeCount, LastError: m.status.LastError,
		RefreshCount: m.status.RefreshCount,
		Items:        make([]state.SubscriptionInfo, 0, len(m.baseCfg.Subscriptions)),
		NodeCache:    make(map[string][]state.NodeDefinition, len(m.nodeCache)),
	}
	for _, rawURL := range m.baseCfg.Subscriptions {
		item := m.items[rawURL]
		result.Items = append(result.Items, state.SubscriptionInfo{
			ScheduleBase: m.scheduleBase[rawURL],
			ID:           item.ID, URL: rawURL, Name: item.Name, Status: item.Status,
			NodeCount: item.NodeCount, Included: item.Included, Enabled: item.Enabled,
			UploadBytes: item.UploadBytes, DownloadBytes: item.DownloadBytes,
			UsedBytes: item.UsedBytes, TotalBytes: item.TotalBytes,
			RemainingBytes: item.RemainingBytes, ExpiresAt: item.ExpiresAt,
			LastRefresh: item.LastRefresh, LastSuccess: item.LastSuccess, LastError: item.LastError,
			AutoUpdate: item.AutoUpdate, RefreshInterval: item.RefreshInterval, NextRefresh: item.NextRefresh,
			FetchChannel: item.FetchChannel,
		})
		definitions := make([]state.NodeDefinition, 0, len(m.nodeCache[rawURL]))
		for _, node := range m.nodeCache[rawURL] {
			definitions = append(definitions, state.NodeDefinition{
				ID:   node.StateID(),
				Name: node.Name, URI: node.URI, Port: node.Port,
				Username: node.Username, Password: node.Password,
				Source: string(node.Source), SubscriptionURL: rawURL,
				Disabled: node.Disabled,
			})
		}
		result.NodeCache[rawURL] = definitions
	}
	return result
}

func (m *Manager) persistState(critical bool) {
	if m.stateStore == nil {
		return
	}
	value := m.persistentState()
	if critical {
		if err := m.stateStore.SaveSubscriptionStateNow(value); err != nil {
			m.logger.Warnf("保存订阅状态失败: %v", err)
		}
		return
	}
	m.stateStore.QueueSubscriptionState(value)
}

func (m *Manager) subscriptionCachePath() string {
	if configPath := m.baseCfg.FilePath(); configPath != "" {
		return filepath.Join(filepath.Dir(configPath), config.SubscriptionCacheFileName)
	}
	if m.baseCfg.NodesFile != "" {
		return filepath.Join(filepath.Dir(m.baseCfg.NodesFile), config.SubscriptionCacheFileName)
	}
	return ""
}

func (m *Manager) loadNodeCache() {
	path := m.subscriptionCachePath()
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			m.logger.Warnf("读取订阅缓存失败: %v", err)
		}
		return
	}
	var cached map[string][]config.NodeConfig
	if err := json.Unmarshal(data, &cached); err != nil {
		m.logger.Warnf("解析订阅缓存失败: %v", err)
		return
	}
	configured := make(map[string]struct{}, len(m.baseCfg.Subscriptions))
	for _, rawURL := range m.baseCfg.Subscriptions {
		configured[rawURL] = struct{}{}
	}
	for rawURL, nodes := range cached {
		if _, ok := configured[rawURL]; !ok {
			continue
		}
		for idx := range nodes {
			nodes[idx].Source = config.NodeSourceSubscription
			nodes[idx].SubscriptionURL = rawURL
			nodes[idx].Disabled = false
		}
		m.nodeCache[rawURL] = nodes
	}
}

func (m *Manager) seedNodeCacheFromConfig() {
	configured := make(map[string]struct{}, len(m.baseCfg.Subscriptions))
	for _, rawURL := range m.baseCfg.Subscriptions {
		configured[rawURL] = struct{}{}
	}
	fromConfig := make(map[string][]config.NodeConfig, len(configured))
	for _, node := range m.baseCfg.Nodes {
		if node.SubscriptionURL == "" {
			continue
		}
		if _, known := configured[node.SubscriptionURL]; !known {
			continue
		}
		node.Disabled = false
		fromConfig[node.SubscriptionURL] = append(fromConfig[node.SubscriptionURL], node)
	}
	for rawURL, nodes := range fromConfig {
		// Prefer the exact local startup set for future pause/resume operations.
		m.nodeCache[rawURL] = nodes
	}
	for _, rawURL := range m.baseCfg.Subscriptions {
		if !m.baseCfg.RecoveredSubscriptionURL(rawURL) || !m.baseCfg.SubscriptionEnabled(rawURL) {
			continue
		}
		if _, present := fromConfig[rawURL]; !present {
			// A committed empty set must replace a stale compatibility cache.
			delete(m.nodeCache, rawURL)
		}
	}
}

func cloneSubscriptionNodeCache(source map[string][]config.NodeConfig) map[string][]config.NodeConfig {
	cloned := make(map[string][]config.NodeConfig, len(source))
	for rawURL, nodes := range source {
		cloned[rawURL] = append([]config.NodeConfig(nil), nodes...)
	}
	return cloned
}

func (m *Manager) saveNodeCache(cache map[string][]config.NodeConfig) {
	path := m.subscriptionCachePath()
	if path == "" {
		return
	}
	data, err := json.MarshalIndent(cache, "", "  ")
	if err != nil {
		m.logger.Warnf("编码订阅缓存失败: %v", err)
		return
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		m.logger.Warnf("写入订阅缓存失败: %v", err)
	}
}

// ID identifies a subscription without exposing its URL.
func ID(rawURL string) string {
	if rawURL == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(rawURL))
	return hex.EncodeToString(sum[:8])
}

func subscriptionName(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err == nil && parsed.Hostname() != "" {
		return parsed.Hostname()
	}
	return "订阅"
}

func newSubscriptionInfo(rawURL string) monitor.SubscriptionInfo {
	return monitor.SubscriptionInfo{
		ID:      ID(rawURL),
		URL:     rawURL,
		Name:    subscriptionName(rawURL),
		Status:  "pending",
		Enabled: true,
	}
}

// reconcileSubscriptionStateLocked keeps runtime status/cache aligned with config URLs.
// The caller must hold m.mu when the manager is already visible to other goroutines.
func (m *Manager) reconcileSubscriptionStateLocked(urls []string) {
	active := make(map[string]struct{}, len(urls))
	for _, rawURL := range urls {
		active[rawURL] = struct{}{}
		if _, ok := m.items[rawURL]; !ok {
			m.items[rawURL] = newSubscriptionInfo(rawURL)
		}
		info := m.items[rawURL]
		info.Enabled = m.baseCfg.SubscriptionEnabled(rawURL)
		if !info.Enabled {
			if info.Status != "expired" && info.Status != "quota_exhausted" {
				info.Status = "disabled"
			}
			info.Included = false
		} else if info.Status == "disabled" {
			// Re-enabling a paused subscription must also restore its visible
			// lifecycle state. The cached nodes are retained, so the subscription
			// is ready to participate again without requiring a remote fetch.
			info.Status = "pending"
		}
		m.items[rawURL] = info
	}
	for rawURL := range m.items {
		if _, ok := active[rawURL]; !ok {
			delete(m.items, rawURL)
			delete(m.nodeCache, rawURL)
			delete(m.scheduleBase, rawURL)
		}
	}
}

// Start starts the catalog timer or subscribes the project to catalog results.
func (m *Manager) Start() {
	m.loopMu.Lock()
	defer m.loopMu.Unlock()
	if m.started || m.ctx.Err() != nil {
		return
	}
	m.started = true
	m.persistState(false)
	if m.scheduledRefresh {
		if m.fetchCoordinator != nil {
			m.unsubscribeFetch = m.fetchCoordinator.registerCatalog(m)
			m.applyProjectSchedules()
		}
		m.loopWG.Go(m.refreshLoop)
	} else if m.fetchCoordinator != nil && m.fetchOwner != "" {
		m.unsubscribeFetch = m.fetchCoordinator.subscribe(m.fetchOwner, m.applySharedFetches)
		if err := m.applySharedFetches(nil); err != nil {
			m.logger.Warnf("应用全局订阅结果失败: %v", err)
		}
	}
}

// Stop drains refreshes before the owning runtime closes its box and store.
func (m *Manager) Stop() {
	m.loopMu.Lock()
	defer m.loopMu.Unlock()
	m.cancel()
	if m.unsubscribeFetch != nil {
		m.unsubscribeFetch()
		m.unsubscribeFetch = nil
	}
	m.loopWG.Wait()
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()

	m.httpClient.CloseIdleConnections()
	if m.scheduledRefresh {
		m.applyPendingProjectSchedules()
	}
	m.persistState(true)
}

// UpdateConfig hot-reloads subscription URLs and refresh settings without restart.
func (m *Manager) UpdateConfig(urls []string, enabled bool, interval time.Duration) {
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if m.ctx.Err() == nil {
		m.updateConfig(urls, enabled, interval)
	}
}

// The caller holds refreshMu across config changes and the resulting refresh.
func (m *Manager) updateConfig(urls []string, enabled bool, interval time.Duration) {
	urls = append([]string(nil), urls...)
	m.mu.Lock()
	renamedFrom, renamedTo, renamed := detectSubscriptionRename(m.items, urls)
	renamedWasDisabled := false
	if renamed {
		renamedWasDisabled = !m.baseCfg.SubscriptionEnabled(renamedFrom) || !m.baseCfg.SubscriptionEnabled(renamedTo)
		if cached, ok := m.nodeCache[renamedFrom]; ok {
			m.nodeCache[renamedTo] = cached
			delete(m.nodeCache, renamedFrom)
		}
		if base, ok := m.scheduleBase[renamedFrom]; ok {
			m.scheduleBase[renamedTo] = base
			delete(m.scheduleBase, renamedFrom)
		}
		if info, ok := m.items[renamedFrom]; ok {
			delete(m.items, renamedFrom)
			info.ID = ID(renamedTo)
			info.URL = renamedTo
			info.Name = subscriptionName(renamedTo)
			info.Enabled = !renamedWasDisabled
			if renamedWasDisabled {
				// A rename must not hide why the subscription is closed.
				if info.Status != "expired" && info.Status != "quota_exhausted" {
					info.Status = "disabled"
				}
				info.Included = false
			}
			m.items[renamedTo] = info
		}
	}
	m.baseCfg.Subscriptions = urls
	if renamed {
		m.baseCfg.SetSubscriptionEnabled(renamedFrom, true)
		m.baseCfg.SetSubscriptionEnabled(renamedTo, !renamedWasDisabled)
	}
	m.baseCfg.PruneDisabledSubscriptions()
	m.baseCfg.SubscriptionRefresh.Enabled = enabled
	if interval > 0 {
		m.baseCfg.SubscriptionRefresh.Interval = interval
	}
	m.reconcileSubscriptionStateLocked(urls)
	m.reconcileSchedulesLocked(time.Now())
	cacheSnapshot := cloneSubscriptionNodeCache(m.nodeCache)
	m.mu.Unlock()
	m.saveNodeCache(cacheSnapshot)
	m.persistState(true)
	if m.scheduledRefresh && m.fetchCoordinator != nil {
		m.fetchCoordinator.retain(urls)
		if renamed {
			if err := m.fetchCoordinator.update(m.sharedFetchResults([]string{renamedTo}), true); err != nil {
				m.logger.Warnf("同步改名后的订阅失败: %v", err)
			}
		}
	}
	m.wakeSchedule()
}

func detectSubscriptionRename(items map[string]monitor.SubscriptionInfo, urls []string) (string, string, bool) {
	desired := make(map[string]struct{}, len(urls))
	for _, rawURL := range urls {
		desired[rawURL] = struct{}{}
	}
	removed := ""
	for rawURL := range items {
		if _, exists := desired[rawURL]; exists {
			continue
		}
		if removed != "" {
			return "", "", false
		}
		removed = rawURL
	}
	added := ""
	for _, rawURL := range urls {
		if _, exists := items[rawURL]; exists {
			continue
		}
		if added != "" {
			return "", "", false
		}
		added = rawURL
	}
	return removed, added, removed != "" && added != ""
}

// UpdateConfigAndRefresh updates subscription config and synchronously waits for
// the first refresh to complete before returning. This ensures the caller (WebUI API)
// can confirm the update took effect.
func (m *Manager) UpdateConfigAndRefresh(urls []string, enabled bool, interval time.Duration) error {
	return m.updateConfigAndRefresh(urls, enabled, interval, nil)
}

// UpdateConfigAndRefreshSelected updates subscription config but fetches only
// the specified subscriptions. Cached nodes from every other subscription are
// retained when the combined node set is rebuilt.
func (m *Manager) UpdateConfigAndRefreshSelected(urls []string, enabled bool, interval time.Duration, refreshURLs []string) error {
	if len(refreshURLs) == 0 {
		return m.UpdateConfigAndRefresh(urls, enabled, interval)
	}
	return m.updateConfigAndRefresh(urls, enabled, interval, append([]string(nil), refreshURLs...))
}

func (m *Manager) updateConfigAndRefresh(urls []string, enabled bool, interval time.Duration, refreshURLs []string) error {
	_, err := m.manualRefresh(refreshURLs, func() { m.updateConfig(urls, enabled, interval) })
	return err
}

// SetSubscriptionEnabled pauses or restores one subscription using its local
// cache. It never fetches the remote subscription.
func (m *Manager) SetSubscriptionEnabled(rawURL string, enabled bool) error {
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if err := m.ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	found := false
	for _, configuredURL := range m.baseCfg.Subscriptions {
		if configuredURL == rawURL {
			found = true
			break
		}
	}
	if !found {
		m.mu.Unlock()
		return fmt.Errorf("订阅不存在")
	}
	if enabled && m.baseCfg.SubscriptionGloballyDisabled(rawURL) {
		// The shared catalog is the owner of this close. Letting a project
		// override it would silently contradict the operator's global decision.
		m.mu.Unlock()
		return fmt.Errorf("订阅已在全局关闭，请先在全局视图开启")
	}
	if enabled {
		// A subscription that has been observed as expired or exhausted can only
		// become usable after a successful refresh updates its metadata and cache.
		info := m.items[rawURL]
		if reason := subscriptionInactiveReason(info); reason != "" {
			m.mu.Unlock()
			return fmt.Errorf("订阅已%s，请先更新订阅", reason)
		}
	}
	// Compare against the state this call actually owns. A manual close lives in
	// the manual list, so it must be recorded even when the subscription is
	// already off for another reason: pausing an auto-closed (expired or
	// exhausted) subscription has to outrank the rule, otherwise the next
	// refresh would reopen what the operator just closed.
	alreadyApplied := m.baseCfg.SubscriptionManuallyDisabled(rawURL)
	if enabled {
		alreadyApplied = m.baseCfg.SubscriptionEnabled(rawURL)
	}
	if alreadyApplied {
		// Keep the in-memory item aligned even when the requested operation is
		// idempotent (for example after restoring a stale persisted snapshot).
		m.reconcileSubscriptionStateLocked(m.baseCfg.Subscriptions)
		m.mu.Unlock()
		return nil
	}
	if enabled && len(m.nodeCache[rawURL]) == 0 {
		m.mu.Unlock()
		return fmt.Errorf("订阅没有本地节点缓存，请先手动更新")
	}
	m.baseCfg.SetSubscriptionEnabled(rawURL, enabled)
	m.reconcileSchedulesLocked(time.Now())
	m.wakeSchedule()
	m.reconcileSubscriptionStateLocked(m.baseCfg.Subscriptions)
	nodes := m.cachedNodesForConfigLocked()
	cacheSnapshot := cloneSubscriptionNodeCache(m.nodeCache)
	m.mu.Unlock()

	if err := m.baseCfg.SaveSettings(); err != nil {
		return fmt.Errorf("保存订阅状态: %w", err)
	}
	m.saveNodeCache(cacheSnapshot)
	if err := m.writeNodesToFile(m.getNodesFilePath(), nodes); err != nil {
		return fmt.Errorf("保存订阅节点缓存: %w", err)
	}

	monitorMgr := m.boxMgr.MonitorManager()
	if monitorMgr != nil && monitorMgr.HasSubscriptionNodes(rawURL) {
		monitorMgr.SetSubscriptionEnabled(rawURL, enabled)
		if enabled && m.boxMgr.AutomaticHealthChecksEnabled() {
			go monitorMgr.ProbeAllNow(m.baseCfg.ProbeTimeoutOrDefault())
		}
	} else if enabled {
		// After a restart, paused nodes are not registered in the active box. Add
		// them back from the persistent per-subscription cache without fetching.
		portMap := m.boxMgr.CurrentPortMap()
		newCfg := m.createNewConfig(nodes)
		if err := m.boxMgr.ReloadWithPortMap(newCfg, portMap); err != nil {
			return fmt.Errorf("应用订阅状态: %w", err)
		}
	}

	m.mu.Lock()
	m.status.NodeCount = countEnabledNodes(nodes)
	m.status.LastError = ""
	m.mu.Unlock()
	m.persistState(true)
	return nil
}

// Read the catalog settings after any pending refresh has persisted its
// lifecycle changes and updated the shared config.
func (m *Manager) SyncCatalogSettings(shared *config.Config, sharedMu *sync.RWMutex) {
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if m.ctx.Err() != nil {
		return
	}
	if sharedMu != nil {
		sharedMu.RLock()
	}
	m.mu.Lock()
	m.baseCfg.DisabledSubscriptions = slices.Clone(shared.DisabledSubscriptions)
	m.baseCfg.AutoDisabledSubscriptions = slices.Clone(shared.AutoDisabledSubscriptions)
	m.baseCfg.SubscriptionUpdates = config.CloneSubscriptionUpdates(shared.SubscriptionUpdates)
	m.reconcileSchedulesLocked(time.Now())
	m.mu.Unlock()
	if sharedMu != nil {
		sharedMu.RUnlock()
	}
	m.wakeSchedule()
	m.persistState(true)
}

// EnableBlockReason reports why a subscription may not be enabled right now.
// An empty string means enabling is allowed. A subscription without a traffic
// quota and without an expiry date is unconstrained and always allowed.
func (m *Manager) EnableBlockReason(rawURL string) string {
	if m == nil {
		return ""
	}
	m.mu.RLock()
	info := m.items[rawURL]
	m.mu.RUnlock()
	return monitor.SubscriptionInactiveReason(info)
}

// subscriptionInactiveReason reports the enable gate for an in-memory item.
func subscriptionInactiveReason(info monitor.SubscriptionInfo) string {
	return monitor.SubscriptionInactiveReason(info)
}

// RefreshNow triggers an immediate refresh.
func (m *Manager) RefreshNow() error {
	_, err := m.manualRefresh(nil, nil)
	return err
}

func (m *Manager) RefreshSelected(urls []string) (monitor.SubscriptionRefreshResult, error) {
	if len(urls) == 0 {
		return monitor.SubscriptionRefreshResult{FailedURLs: []string{}}, nil
	}
	return m.manualRefresh(urls, nil)
}

func (m *Manager) manualRefresh(urls []string, updateConfig func()) (monitor.SubscriptionRefreshResult, error) {
	m.refreshMu.Lock()
	if updateConfig != nil && m.ctx.Err() == nil {
		updateConfig()
	}
	completed, err := m.refreshSubscriptions(urls, false)
	m.mu.RLock()
	result := monitor.SubscriptionRefreshResult{FailedURLs: []string{}, SyncError: m.status.LastSyncError}
	m.mu.RUnlock()
	var catalog *Manager
	if !m.scheduledRefresh && m.fetchCoordinator != nil && len(completed) > 0 {
		catalog = m.fetchCoordinator.recordProjectSuccesses(completed)
	}
	// The catalog may be waiting for this project to apply a global refresh.
	// Release the project lock before asking the catalog to persist its deadlines.
	m.refreshMu.Unlock()
	if catalog != nil {
		catalog.applyProjectSchedules()
	}
	for _, rawURL := range urls {
		if _, ok := completed[rawURL]; !ok {
			result.FailedURLs = append(result.FailedURLs, rawURL)
		}
	}
	return result, err
}

// Status returns the current refresh status.
func (m *Manager) Status() monitor.SubscriptionStatus {
	m.mu.RLock()
	status := m.status
	m.mu.RUnlock()

	// Check if nodes have been modified since last refresh
	status.NodesModified = m.CheckNodesModified()
	return status
}

// Subscriptions returns per-subscription state in configured order.
func (m *Manager) Subscriptions() []monitor.SubscriptionInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]monitor.SubscriptionInfo, 0, len(m.baseCfg.Subscriptions))
	for _, rawURL := range m.baseCfg.Subscriptions {
		info, ok := m.items[rawURL]
		if !ok {
			info = newSubscriptionInfo(rawURL)
		}
		info.Enabled = m.baseCfg.SubscriptionEnabled(rawURL)
		if !info.Enabled {
			// Keep expired/quota_exhausted visible: the UI relies on it to keep
			// the enable toggle disabled until the subscription is refreshed.
			if info.Status != "expired" && info.Status != "quota_exhausted" {
				info.Status = "disabled"
			}
			info.Included = false
		} else if info.Status == "disabled" {
			info.Status = "pending"
		}
		if info.NodeCount == 0 {
			info.NodeCount = len(m.nodeCache[rawURL])
		}
		info.BlockReason = monitor.SubscriptionInactiveReason(info)
		result = append(result, info)
	}
	return result
}

// refreshSubscriptions fetches a manual selection or the URLs due on the catalog
// timer. The caller holds refreshMu through the update and its publication.
func (m *Manager) refreshSubscriptions(refreshURLs []string, automatic bool) (map[string]time.Time, error) {
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.status.IsRefreshing = true
	m.status.LastSyncError = ""
	previousCache := cloneSubscriptionNodeCache(m.nodeCache)
	previousItems := cloneSubscriptionItems(m.items)
	previousAutoDisabled := append([]string(nil), m.baseCfg.AutoDisabledSubscriptions...)
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.status.IsRefreshing = false
		m.mu.Unlock()
		m.wakeSchedule()
	}()

	results := m.fetchSubscriptions(refreshURLs)
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	refreshErr := m.recordFetchResultsLocked(results)
	nodes := m.cachedNodesForConfigLocked()
	m.mu.Unlock()

	if refreshErr == nil {
		if err := m.reloadSubscriptionNodes(nodes); err != nil {
			refreshErr = err
			m.mu.Lock()
			m.nodeCache = previousCache
			m.items = previousItems
			m.baseCfg.AutoDisabledSubscriptions = previousAutoDisabled
			for _, result := range results {
				item := m.items[result.url]
				item.LastRefresh = result.info.LastRefresh
				item.LastError = err.Error()
				if result.err != nil {
					item.LastError = result.err.Error()
				}
				if monitor.SubscriptionStatusCloseReason(item.Status) == "" {
					item.Status = "error"
				}
				m.items[result.url] = item
			}
			nodes = m.cachedNodesForConfigLocked()
			m.mu.Unlock()
			m.restoreNodesFile(nodes)
		}
	}

	m.mu.Lock()
	m.status.LastRefresh = time.Now()
	m.status.NodeCount = countEnabledNodes(nodes)
	m.status.LastError = ""
	if refreshErr != nil {
		m.status.LastError = refreshErr.Error()
		m.logger.Warnf("更新订阅失败: %v", refreshErr)
	}
	m.status.RefreshCount++
	// Record each URL's own completion time, after its nodes have been applied.
	// Timed attempts also rearm failures so an overdue URL cannot spin.
	completed := make(map[string]time.Time, len(results))
	for _, result := range results {
		if automatic || (refreshErr == nil && result.err == nil && result.info.LastError == "") {
			completed[result.url] = result.info.LastRefresh
		}
	}
	if m.scheduledRefresh {
		m.advanceSchedulesLocked(completed)
	}
	m.reconcileSchedulesLocked(time.Now())
	m.mu.Unlock()
	m.persistRefresh(previousAutoDisabled)

	var syncErr error
	if m.refreshObserver != nil {
		if err := m.refreshObserver(); err != nil {
			syncErr = fmt.Errorf("同步全局订阅目录失败: %w", err)
		}
	}
	if m.scheduledRefresh && m.fetchCoordinator != nil {
		urls := make([]string, 0, len(results))
		for _, result := range results {
			urls = append(urls, result.url)
		}
		syncErr = errors.Join(syncErr, m.fetchCoordinator.update(m.sharedFetchResults(urls), true))
	}
	if syncErr != nil {
		m.mu.Lock()
		m.status.LastSyncError = syncErr.Error()
		m.mu.Unlock()
		m.logger.Warnf("同步全局订阅结果失败: %v", syncErr)
	}
	return completed, refreshErr
}

func (m *Manager) persistRefresh(previousAutoDisabled []string) {
	m.mu.RLock()
	cache := cloneSubscriptionNodeCache(m.nodeCache)
	cfg := *m.baseCfg
	m.mu.RUnlock()
	m.saveNodeCache(cache)
	if !slices.Equal(cfg.AutoDisabledSubscriptions, previousAutoDisabled) {
		if err := cfg.SaveSubscriptionAutoDisabled(); err != nil {
			m.logger.Warnf("保存订阅自动状态失败: %v", err)
		}
	}
	m.persistState(true)
}

func (m *Manager) reloadSubscriptionNodes(nodes []config.NodeConfig) error {
	nodesPath := m.getNodesFilePath()
	if err := m.writeNodesToFile(nodesPath, nodes); err != nil {
		return fmt.Errorf("写入订阅节点文件失败: %w", err)
	}
	portMap := m.boxMgr.CurrentPortMap()
	if err := m.boxMgr.ReloadWithPortMap(m.createNewConfig(nodes), portMap); err != nil {
		return fmt.Errorf("重新加载订阅节点失败: %w", err)
	}
	m.mu.Lock()
	m.lastSubHash = m.computeNodesHash(nodes)
	if info, err := os.Stat(nodesPath); err == nil {
		m.lastNodesModTime = info.ModTime()
	}
	m.status.NodesModified = false
	m.mu.Unlock()
	return nil
}

func (m *Manager) restoreNodesFile(nodes []config.NodeConfig) {
	if err := m.writeNodesToFile(m.getNodesFilePath(), nodes); err != nil {
		m.logger.Warnf("回滚订阅节点文件失败: %v", err)
	}
}

// getNodesFilePath returns the path to nodes.txt.
func (m *Manager) getNodesFilePath() string {
	if m.baseCfg.NodesFile != "" {
		return m.baseCfg.NodesFile
	}
	return filepath.Join(filepath.Dir(m.baseCfg.FilePath()), "nodes.txt")
}

// writeNodesToFile writes nodes to a file (one URI per line).
func (m *Manager) writeNodesToFile(path string, nodes []config.NodeConfig) error {
	var lines []string
	for _, node := range nodes {
		lines = append(lines, node.URI)
	}
	content := strings.Join(lines, "\n")
	if len(lines) > 0 {
		content += "\n"
	}
	return os.WriteFile(path, []byte(content), 0o644)
}

// computeNodesHash computes a hash of node URIs for change detection.
func (m *Manager) computeNodesHash(nodes []config.NodeConfig) string {
	var uris []string
	for _, node := range nodes {
		uris = append(uris, node.URI)
	}
	content := strings.Join(uris, "\n")
	hash := sha256.Sum256([]byte(content))
	return hex.EncodeToString(hash[:])
}

// CheckNodesModified checks if nodes.txt has been modified since last refresh.
// Uses file modification time as a fast path to avoid unnecessary file reads.
func (m *Manager) CheckNodesModified() bool {
	m.mu.RLock()
	lastHash := m.lastSubHash
	lastMod := m.lastNodesModTime
	m.mu.RUnlock()

	if lastHash == "" {
		return false // No previous refresh, can't determine modification
	}

	nodesFilePath := m.getNodesFilePath()

	// Fast path: check modification time first
	info, err := os.Stat(nodesFilePath)
	if err != nil {
		return false // File doesn't exist or can't stat
	}
	modTime := info.ModTime()
	if !modTime.After(lastMod) {
		return false // File hasn't been modified
	}

	// Slow path: file was modified, compute hash
	data, err := os.ReadFile(nodesFilePath)
	if err != nil {
		return false // File doesn't exist or can't read
	}

	// Parse nodes from file content
	var nodes []config.NodeConfig
	lines := strings.Split(string(data), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if config.IsProxyURI(line) {
			nodes = append(nodes, config.NodeConfig{URI: line})
		}
	}

	currentHash := m.computeNodesHash(nodes)
	changed := currentHash != lastHash

	// Update cached mod time
	m.mu.Lock()
	m.lastNodesModTime = modTime
	m.mu.Unlock()

	return changed
}

// MarkNodesModified updates the modification status.
func (m *Manager) MarkNodesModified() {
	m.mu.Lock()
	m.status.NodesModified = true
	m.mu.Unlock()
}

type subscriptionFetchResult struct {
	url     string
	nodes   []config.NodeConfig
	info    monitor.SubscriptionInfo
	err     error
	channel string
}

func parseSubscriptionUserInfo(header string, info *monitor.SubscriptionInfo) {
	for _, field := range strings.Split(header, ";") {
		parts := strings.SplitN(strings.TrimSpace(field), "=", 2)
		if len(parts) != 2 {
			continue
		}
		value, err := strconv.ParseInt(strings.Trim(strings.TrimSpace(parts[1]), "\""), 10, 64)
		if err != nil || value < 0 {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(parts[0])) {
		case "upload":
			info.UploadBytes = value
		case "download":
			info.DownloadBytes = value
		case "total":
			info.TotalBytes = value
		case "expire":
			info.ExpiresAt = value
		}
	}
	info.UsedBytes = info.UploadBytes + info.DownloadBytes
	if info.TotalBytes > info.UsedBytes {
		info.RemainingBytes = info.TotalBytes - info.UsedBytes
	}
}

// applySharedFetches imports completed catalog results for the subscriptions
// this project uses. An empty selection catches up from the persisted catalog.
func (m *Manager) applySharedFetches(urls []string) error {
	if urls != nil {
		m.mu.RLock()
		member := slices.ContainsFunc(urls, func(rawURL string) bool {
			_, ok := m.items[rawURL]
			return ok
		})
		m.mu.RUnlock()
		if !member {
			return nil
		}
	}
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if m.ctx.Err() != nil {
		return nil
	}

	m.mu.Lock()
	if urls == nil {
		urls = m.baseCfg.Subscriptions
	}
	updates := m.fetchCoordinator.results(urls)
	updates = slices.DeleteFunc(updates, func(update sharedFetchResult) bool {
		current, configured := m.items[update.info.URL]
		return !configured || (!update.info.LastRefresh.After(current.LastRefresh) &&
			m.baseCfg.SubscriptionGloballyAutoDisabled(update.info.URL) == update.autoDisabled)
	})
	if len(updates) == 0 {
		m.mu.Unlock()
		return nil
	}
	previousNodes := m.cachedNodesForConfigLocked()
	previousCache := cloneSubscriptionNodeCache(m.nodeCache)
	previousItems := cloneSubscriptionItems(m.items)
	previousCfg := *m.baseCfg
	previousCfg.AutoDisabledSubscriptions = append([]string(nil), m.baseCfg.AutoDisabledSubscriptions...)
	var lastRefresh time.Time
	var lastError string
	var gateChanged bool
	for _, update := range updates {
		item := update.info
		rawURL := item.URL
		previousGate := m.baseCfg.SubscriptionGloballyDisabled(rawURL)
		m.baseCfg.SetInheritedSubscriptionAutoDisabled(rawURL, update.autoDisabled)
		gateChanged = gateChanged || previousGate != m.baseCfg.SubscriptionGloballyDisabled(rawURL)
		current := m.items[rawURL]
		if !item.LastRefresh.After(current.LastRefresh) {
			continue
		}
		if item.Status == "error" && (current.LastSuccess.After(item.LastSuccess) ||
			(item.LastSuccess.IsZero() && len(update.nodes) == 0 && !update.autoDisabled)) {
			// A failed catalog attempt can still carry a successful update the
			// project missed, but must preserve fresher project-local data.
			item = carryOverSubscriptionLimits(current, item)
			item.FetchChannel = current.FetchChannel
			item.LastSuccess = current.LastSuccess
		} else {
			m.baseCfg.SetSubscriptionAutoDisabled(rawURL, false)
			m.nodeCache[rawURL] = append([]config.NodeConfig(nil), update.nodes...)
		}
		m.items[rawURL] = item
		if item.LastRefresh.After(lastRefresh) {
			lastRefresh = item.LastRefresh
		}
		if item.LastError != "" {
			lastError = item.LastError
		}
	}
	m.reconcileSchedulesLocked(time.Now())
	nodes := m.cachedNodesForConfigLocked()
	m.status.IsRefreshing = true
	m.mu.Unlock()

	if gateChanged || !slices.Equal(previousNodes, nodes) {
		if err := m.reloadSubscriptionNodes(nodes); err != nil {
			m.mu.Lock()
			m.nodeCache = previousCache
			m.items = previousItems
			m.baseCfg.AutoDisabledSubscriptions = previousCfg.AutoDisabledSubscriptions
			m.baseCfg.CopyInheritedSubscriptionDisables(&previousCfg)
			m.status.IsRefreshing = false
			m.status.LastError = err.Error()
			m.mu.Unlock()
			m.restoreNodesFile(previousNodes)
			return err
		}
	}

	m.mu.Lock()
	m.status.IsRefreshing = false
	if lastRefresh.After(m.status.LastRefresh) {
		m.status.LastRefresh = lastRefresh
	}
	m.status.NodeCount = countEnabledNodes(nodes)
	if !lastRefresh.IsZero() {
		m.status.LastError = lastError
	}
	m.status.RefreshCount++
	m.mu.Unlock()
	m.persistRefresh(previousCfg.AutoDisabledSubscriptions)
	return nil
}

func cloneSubscriptionItems(source map[string]monitor.SubscriptionInfo) map[string]monitor.SubscriptionInfo {
	cloned := make(map[string]monitor.SubscriptionInfo, len(source))
	for rawURL, info := range source {
		cloned[rawURL] = info
	}
	return cloned
}

// fetchSubscriptionDirect fetches one subscription using the default rule
// (a direct request that only honours the process environment), then retries
// through the project's own proxy entry and finally through the workspace-wide
// system proxy. The result records which channel produced it so the refresh
// summary can report how every subscription was obtained.
func (m *Manager) fetchSubscriptionDirect(ctx context.Context, rawURL string, timeout time.Duration) subscriptionFetchResult {
	// This project's own proxy entry is one of the fallback channels below, so
	// the retry will land in the node pool exactly like a client request. Tell
	// the pool up front that this host is Proxy2API's own traffic: counting it
	// as a node application would keep resetting the project's idle timer and,
	// when the refresh interval is shorter than the cool-down duration, stop the
	// project from ever entering cool-down.
	m.registerInternalSubscriptionHost(rawURL)

	direct := m.fetchSubscriptionOnce(ctx, rawURL, timeout, m.httpClient, FetchChannelDirect)
	if !subscriptionFetchFailed(direct) {
		return direct
	}

	result := direct
	failures := []string{fmt.Sprintf("直连: %v", direct.err)}

	// Stage 2: the project's own proxy entry. It routes through the nodes this
	// project already has, so it can reach a provider that blocks the host.
	// The shared catalog has no project, so it skips straight to the system
	// proxy below.
	if proxyURL := m.currentProjectProxyURL(); proxyURL != "" {
		result, failures = m.retrySubscriptionViaProxy(ctx, rawURL, timeout, proxyURL, FetchChannelProjectProxy, failures, result)
		if !subscriptionFetchFailed(result) {
			return result
		}
	}
	// Stage 3: the proxy configured in the system settings.
	if proxyURL := m.currentSystemProxyURL(); proxyURL != "" {
		result, failures = m.retrySubscriptionViaProxy(ctx, rawURL, timeout, proxyURL, FetchChannelSystemProxy, failures, result)
		if !subscriptionFetchFailed(result) {
			return result
		}
	}

	// Every channel failed. Report the direct error first and keep the retry
	// errors as context, so the panel explains why the fallback did not help.
	combined := strings.Join(failures, "；")
	result.err = fmt.Errorf("%s", combined)
	result.channel = ""
	result.info.Status = "error"
	result.info.LastError = combined
	result.info.FetchChannel = ""
	return result
}

// retrySubscriptionViaProxy performs one proxied attempt. A failed attempt is
// returned as the new "latest" result so a following stage reports its own
// error, while the accumulated failure list keeps the whole story.
func (m *Manager) retrySubscriptionViaProxy(
	ctx context.Context,
	rawURL string,
	timeout time.Duration,
	proxyURL string,
	channel string,
	failures []string,
	previous subscriptionFetchResult,
) (subscriptionFetchResult, []string) {
	label := FetchChannelLabel(channel)
	client, err := config.NewProxyHTTPClient(proxyURL, timeout)
	if err != nil {
		m.logger.Warnf("订阅 %s 的%s不可用: %v", config.RedactURL(rawURL), label, err)
		return previous, append(failures, fmt.Sprintf("%s(%s): %v", label, config.RedactURL(proxyURL), err))
	}
	attempt := m.fetchSubscriptionOnce(ctx, rawURL, timeout, client, channel)
	client.CloseIdleConnections()
	if !subscriptionFetchFailed(attempt) {
		m.logger.Infof("订阅 %s 直连失败，已改用%s %s 更新成功", config.RedactURL(rawURL), label, config.RedactURL(proxyURL))
		return attempt, failures
	}
	m.logger.Warnf("订阅 %s 经%s %s 更新仍失败: %v", config.RedactURL(rawURL), label, config.RedactURL(proxyURL), attempt.err)
	return attempt, append(failures, fmt.Sprintf("%s(%s): %v", label, config.RedactURL(proxyURL), attempt.err))
}

func (m *Manager) currentProjectProxyURL() string {
	if m.projectProxyURL == nil {
		return ""
	}
	return strings.TrimSpace(m.projectProxyURL())
}

// registerInternalSubscriptionHost tells this project's node pool that requests
// to the subscription's host are Proxy2API's own traffic rather than a client
// application. It is registered for every fetch, not only the proxy fallback:
// the direct attempt never touches the pool, so the cost is a single hostname,
// and it also covers a system proxy that happens to point back at this project.
func (m *Manager) registerInternalSubscriptionHost(rawURL string) {
	if m.boxMgr == nil {
		return
	}
	monitorMgr := m.boxMgr.MonitorManager()
	if monitorMgr == nil {
		return
	}
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return
	}
	host := parsed.Hostname()
	if host == "" {
		return
	}
	monitorMgr.RegisterInternalDestination(host)
}

func (m *Manager) currentSystemProxyURL() string {
	if m.systemProxyURL == nil {
		return ""
	}
	return strings.TrimSpace(m.systemProxyURL())
}

// fetchSubscriptionOnce performs a single fetch attempt with the given client
// and records which channel it belongs to.
func (m *Manager) fetchSubscriptionOnce(ctx context.Context, rawURL string, timeout time.Duration, client *http.Client, channel string) subscriptionFetchResult {
	info := newSubscriptionInfo(rawURL)
	info.LastRefresh = time.Now()
	info.FetchChannel = channel
	result := subscriptionFetchResult{url: rawURL, info: info, channel: channel}

	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		result.err = fmt.Errorf("无效的订阅地址")
		result.info.Status = "error"
		result.info.LastError = result.err.Error()
		return result
	}

	requestCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		result.err = fmt.Errorf("创建订阅请求失败: %w", err)
		result.info.Status = "error"
		result.info.LastError = result.err.Error()
		return result
	}
	config.ApplySubscriptionRequestHeaders(req)

	resp, err := client.Do(req)
	if err != nil {
		result.err = fmt.Errorf("获取订阅失败: %w", err)
		result.info.Status = "error"
		result.info.LastError = result.err.Error()
		return result
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result.err = fmt.Errorf("订阅返回状态码 %d", resp.StatusCode)
		result.info.Status = "error"
		result.info.LastError = result.err.Error()
		return result
	}

	parseSubscriptionUserInfo(resp.Header.Get("Subscription-Userinfo"), &result.info)
	inactiveStatus := ""
	if result.info.ExpiresAt > 0 && result.info.ExpiresAt <= time.Now().Unix() {
		inactiveStatus = "expired"
	}
	if inactiveStatus == "" && result.info.TotalBytes > 0 && result.info.UsedBytes >= result.info.TotalBytes {
		inactiveStatus = "quota_exhausted"
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSubscriptionBodySize+1))
	if err != nil {
		readErr := fmt.Errorf("读取订阅响应失败: %w", err)
		if inactiveStatus != "" {
			result.info.Status = inactiveStatus
			result.info.LastError = readErr.Error()
			return result
		}
		result.err = readErr
		result.info.Status = "error"
		result.info.LastError = result.err.Error()
		return result
	}
	if len(body) > maxSubscriptionBodySize {
		if inactiveStatus != "" {
			result.info.Status = inactiveStatus
			result.info.LastError = fmt.Sprintf("订阅内容超过 %d 字节", maxSubscriptionBodySize)
			return result
		}
		result.err = fmt.Errorf("订阅内容超过 %d 字节", maxSubscriptionBodySize)
		result.info.Status = "error"
		result.info.LastError = result.err.Error()
		return result
	}

	result.nodes, err = config.ParseSubscriptionContent(strings.TrimSpace(string(body)))
	if err != nil || len(result.nodes) == 0 {
		if err == nil {
			err = fmt.Errorf("订阅没有可用节点")
		}
		if inactiveStatus != "" {
			result.info.Status = inactiveStatus
			result.info.LastError = err.Error()
			return result
		}
		result.err = err
		result.info.Status = "error"
		result.info.LastError = err.Error()
		return result
	}
	result.info.NodeCount = len(result.nodes)
	if inactiveStatus != "" {
		result.info.Status = inactiveStatus
		return result
	}
	result.info.Status = "active"
	result.info.Included = true
	result.info.Enabled = true
	for idx := range result.nodes {
		result.nodes[idx].Source = config.NodeSourceSubscription
		result.nodes[idx].SubscriptionURL = rawURL
		result.nodes[idx].Disabled = false
	}
	return result
}

// cachedNodesForConfigLocked returns every cached subscription node. Paused
// subscriptions remain present but are marked disabled so the builder can keep
// their state without routing or probing through them. The caller must hold m.mu.
func (m *Manager) cachedNodesForConfigLocked() []config.NodeConfig {
	allNodes := make([]config.NodeConfig, 0)
	seen := make(map[string]struct{})
	for _, enabledPass := range []bool{true, false} {
		for _, rawURL := range m.baseCfg.Subscriptions {
			enabled := m.baseCfg.SubscriptionEnabled(rawURL)
			if enabled != enabledPass {
				continue
			}
			info := m.items[rawURL]
			info.Enabled = enabled
			info.NodeCount = len(m.nodeCache[rawURL])
			info.Included = enabled && info.NodeCount > 0
			if !enabled && info.Status != "expired" && info.Status != "quota_exhausted" {
				info.Status = "disabled"
			}
			m.items[rawURL] = info
			for _, cached := range m.nodeCache[rawURL] {
				node := cached
				node.Source = config.NodeSourceSubscription
				node.SubscriptionURL = rawURL
				node.Disabled = !enabled
				if m.baseCfg.NodeExcluded(node) {
					continue
				}
				key := node.NodeKey()
				if _, duplicate := seen[key]; duplicate {
					continue
				}
				seen[key] = struct{}{}
				allNodes = append(allNodes, node)
			}
		}
	}
	return allNodes
}

func countEnabledNodes(nodes []config.NodeConfig) int {
	count := 0
	for _, node := range nodes {
		if !node.Disabled {
			count++
		}
	}
	return count
}

// fetchSubscriptions contacts each selected URL once. A nil selection updates
// every configured URL, including those paused by the operator.
func (m *Manager) fetchSubscriptions(requestedURLs []string) []subscriptionFetchResult {
	m.mu.RLock()
	configured := append([]string(nil), m.baseCfg.Subscriptions...)
	timeout := m.baseCfg.SubscriptionRefresh.Timeout
	concurrency := m.baseCfg.SubscriptionRefresh.FetchConcurrency
	m.mu.RUnlock()

	urls := configured
	if requestedURLs != nil {
		known := make(map[string]bool, len(configured))
		for _, rawURL := range configured {
			known[rawURL] = true
		}
		urls = make([]string, 0, len(requestedURLs))
		for _, rawURL := range requestedURLs {
			if known[rawURL] {
				urls = append(urls, rawURL)
				delete(known, rawURL)
			}
		}
	}
	if len(urls) == 0 {
		return nil
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	if concurrency <= 0 {
		concurrency = 8
	}

	results := make([]subscriptionFetchResult, len(urls))
	sem := make(chan struct{}, min(concurrency, len(urls)))
	var wg sync.WaitGroup
	for index, rawURL := range urls {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			result := m.fetchSubscriptionDirect(m.ctx, rawURL, timeout)
			result.info.LastRefresh = time.Now()
			results[index] = result
		})
	}
	wg.Wait()
	return results
}

// The caller holds mu. Failed fetches keep the last usable metadata and nodes.
func (m *Manager) recordFetchResultsLocked(results []subscriptionFetchResult) error {
	if len(results) == 0 {
		return nil
	}
	failed, direct, proxy := 0, 0, 0
	var lastErr error
	for _, result := range results {
		rawURL := result.url
		previous := m.items[rawURL]
		result.info.AutoUpdate = previous.AutoUpdate
		result.info.RefreshInterval = previous.RefreshInterval
		result.info.NextRefresh = previous.NextRefresh
		switch {
		case result.err != nil:
			failed++
			lastErr = result.err
			result.info = carryOverSubscriptionLimits(previous, result.info)
			result.info.FetchChannel = previous.FetchChannel
			result.info.LastSuccess = previous.LastSuccess
		case result.channel == FetchChannelProjectProxy || result.channel == FetchChannelSystemProxy:
			proxy++
		default:
			direct++
		}

		if result.err == nil {
			result.info.LastSuccess = result.info.LastRefresh
			if result.info.Status == "active" {
				m.nodeCache[rawURL] = append([]config.NodeConfig(nil), result.nodes...)
				m.baseCfg.SetSubscriptionAutoDisabled(rawURL, false)
			} else {
				delete(m.nodeCache, rawURL)
				m.baseCfg.SetSubscriptionAutoDisabled(rawURL, true)
			}
		}
		m.items[rawURL] = result.info
	}
	m.status.LastFetchDirect = direct
	m.status.LastFetchProxy = proxy
	m.status.LastFetchFailed = failed
	m.logger.Infof("订阅更新结果: 直连成功 %d，经代理成功 %d，失败 %d", direct, proxy, failed)
	if failed == len(results) {
		return lastErr
	}
	return nil
}

// carryOverSubscriptionLimits copies the previously known quota and expiry
// fields onto an item that carries no fresh metadata (a failed fetch). Traffic
// and expiry are only ever cleared by a successful fetch that reports them
// absent, never by an outage.
func carryOverSubscriptionLimits(previous, current monitor.SubscriptionInfo) monitor.SubscriptionInfo {
	current.UploadBytes = previous.UploadBytes
	current.DownloadBytes = previous.DownloadBytes
	current.UsedBytes = previous.UsedBytes
	current.TotalBytes = previous.TotalBytes
	current.ExpiresAt = previous.ExpiresAt
	current.RemainingBytes = 0
	if current.TotalBytes > current.UsedBytes {
		current.RemainingBytes = current.TotalBytes - current.UsedBytes
	}
	return current
}

// createNewConfig creates a new config with updated nodes while preserving other settings.
func (m *Manager) createNewConfig(nodes []config.NodeConfig) *config.Config {
	// Start from the current running config so settings changed after the
	// subscription manager was created (for example sticky.fixed_node) survive a
	// later subscription refresh.
	var currentCfg *config.Config
	if m.boxMgr != nil {
		currentCfg = m.boxMgr.CurrentConfigSnapshot()
	}
	m.mu.RLock()
	if currentCfg == nil {
		currentCfg = m.baseCfg
	}
	newCfg := *currentCfg
	newCfg.Subscriptions = append([]string(nil), m.baseCfg.Subscriptions...)
	newCfg.DisabledSubscriptions = append([]string(nil), m.baseCfg.DisabledSubscriptions...)
	newCfg.AutoDisabledSubscriptions = append([]string(nil), m.baseCfg.AutoDisabledSubscriptions...)
	newCfg.CopyInheritedSubscriptionDisables(m.baseCfg)
	newCfg.SubscriptionRefresh = m.baseCfg.SubscriptionRefresh
	m.mu.RUnlock()

	// Mark all subscription nodes with proper source
	for i := range nodes {
		nodes[i].Source = config.NodeSourceSubscription
	}

	// Keep manually configured nodes when rebuilding the subscription nodes.
	mergedNodes := make([]config.NodeConfig, 0, len(currentCfg.Nodes)+len(nodes))
	for _, node := range currentCfg.Nodes {
		if node.Source == config.NodeSourceInline {
			mergedNodes = append(mergedNodes, node)
		}
	}
	for _, node := range nodes {
		if node.Disabled {
			continue
		}
		mergedNodes = append(mergedNodes, node)
	}

	// Port and credential assignment is owned by NormalizeWithPortMap (invoked
	// via ReloadWithPortMap): it preserves the port of any node whose stable
	// identity is unchanged and assigns fresh, collision-free ports to the rest.
	// Pre-assigning sequential ports here would override that preservation and
	// could collide with a preserved port, so it is intentionally left to the
	// normalize step.

	// Process node names
	for i := range mergedNodes {
		mergedNodes[i].Name = strings.TrimSpace(mergedNodes[i].Name)
		mergedNodes[i].URI = strings.TrimSpace(mergedNodes[i].URI)

		// Auto-extract name from URI if not provided
		if mergedNodes[i].Name == "" {
			mergedNodes[i].Name = config.ExtractNodeName(mergedNodes[i].URI)
		}
		if mergedNodes[i].Name == "" {
			mergedNodes[i].Name = fmt.Sprintf("node-%d", i)
		}
	}

	newCfg.Nodes = mergedNodes
	return &newCfg
}

type defaultLogger struct{}

func (defaultLogger) Infof(format string, args ...any) {
	log.Printf("[subscription] "+format, args...)
}

func (defaultLogger) Warnf(format string, args ...any) {
	log.Printf("[订阅] 警告: "+format, args...)
}

func (defaultLogger) Errorf(format string, args ...any) {
	log.Printf("[订阅] 错误: "+format, args...)
}
