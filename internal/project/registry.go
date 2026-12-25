package project

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"Proxy2API/internal/config"
	"Proxy2API/internal/monitor"
	"Proxy2API/internal/subscription"
)

var ErrProjectNotFound = errors.New("项目不存在")

// Registry owns the global project catalog while each Runtime owns its mutable
// proxy resources.
type Registry struct {
	mu               sync.RWMutex
	catalogMu        sync.Mutex
	workspace        *config.Workspace
	parentCtx        context.Context
	sharedPath       string
	sharedCfg        *config.Config
	sharedMu         *sync.RWMutex
	fetchCoordinator *subscription.FetchCoordinator
	probeCoordinator *monitor.ProbeCoordinator
	ports            *PortRegistry
	runtimes         map[string]*Runtime
	catalog          *CatalogRuntime
}

func NewRegistry(parent context.Context, workspace *config.Workspace) (*Registry, error) {
	if workspace == nil {
		return nil, errors.New("项目注册表缺少工作区")
	}
	if parent == nil {
		parent = context.Background()
	}
	if err := workspace.Validate(); err != nil {
		return nil, err
	}
	sharedPath := strings.TrimSpace(workspace.SharedConfigPath())
	if sharedPath == "" {
		return nil, errors.New("项目注册表缺少共享源配置")
	}
	if err := migrateSharedSources(workspace); err != nil {
		return nil, err
	}
	sharedCfg, err := config.LoadShared(sharedPath)
	if err != nil {
		return nil, fmt.Errorf("加载共享源配置失败: %w", err)
	}
	if err := migrateSubscriptionUpdates(workspace, sharedCfg); err != nil {
		return nil, err
	}
	r := &Registry{
		workspace:        workspace,
		parentCtx:        parent,
		sharedPath:       sharedPath,
		sharedCfg:        sharedCfg,
		sharedMu:         &sync.RWMutex{},
		fetchCoordinator: subscription.NewFetchCoordinator(),
		probeCoordinator: monitor.NewProbeCoordinator(),
		ports:            NewPortRegistry(workspace.Management.Listen),
		runtimes:         make(map[string]*Runtime, len(workspace.Projects)),
	}
	r.catalog = NewCatalogRuntime(parent, sharedCfg, r.sharedMu, r.reloadSharedConfigFromDisk,
		WithCatalogProbeCoordinator(r.probeCoordinator),
		WithCatalogFetchCoordinator(r.fetchCoordinator),
		WithCatalogSystemProxyURL(r.systemProxyURL),
		WithCatalogGlobalProbeTarget(r.probeTargetOverride),
	)
	r.catalog.catalogProbes = r.catalogProbeResolver
	catalogChanged := false
	for _, id := range workspace.SortedProjectIDs() {
		spec := workspace.Projects[id]
		if spec.ClashAPIPort == 0 {
			port, err := r.ports.NextAvailable(9092)
			if err != nil {
				return nil, fmt.Errorf("为项目 %q 分配流量 API 端口失败: %w", id, err)
			}
			spec.ClashAPIPort = port
			workspace.Projects[id] = spec
			catalogChanged = true
		}
		if err := r.ports.Claim(id, spec.ClashAPIPort, "internal traffic API"); err != nil {
			return nil, err
		}
		path, err := workspace.ProjectConfigPath(id)
		if err != nil {
			return nil, err
		}
		if cfg, err := config.LoadProjectReadOnlyWithShared(path, sharedCfg); err == nil {
			cfg.ClashAPIPort = spec.ClashAPIPort
			// Restore node ports against the ports already reserved by earlier
			// projects in this loop, so sibling projects never write the same
			// proxy port into their sidecars at registry construction time.
			if cfg.Mode == "multi-port" || cfg.Mode == "hybrid" {
				if err := cfg.NormalizePersistedPortsRespecting(r.ports.ReservedPorts(id)); err != nil {
					log.Printf("[项目:%s] 规范化节点端口失败: %v", id, err)
				}
			}
			if err := r.ports.Reserve(id, cfg); err != nil {
				log.Printf("[项目:%s] 配置的端口无法保留: %v", id, err)
			}
		}
		r.runtimes[id] = NewRuntime(parent, id, path, sharedPath, sharedCfg, r.sharedMu, spec.ClashAPIPort, r.ports,
			WithFetchCoordinator(r.fetchCoordinator),
			WithProbeCoordinator(r.probeCoordinator),
			WithSystemProxyURL(r.systemProxyURL),
			WithGlobalProbeTarget(r.probeTargetOverride),
		)
		// A project the operator parked before the restart comes back parked.
		r.runtimes[id].SetManualCooldown(spec.ManualCooling())
	}
	if catalogChanged && workspace.Persisted() {
		if err := workspace.Save(); err != nil {
			return nil, err
		}
	}
	if err := r.catalog.Start(); err != nil {
		log.Printf("[共享目录] 启动失败: %v", err)
	}
	return r, nil
}

func migrateSharedSources(workspace *config.Workspace) error {
	sharedPath := workspace.SharedConfigPath()
	legacyPath := workspace.LegacyConfigPath()
	_, sharedErr := os.Stat(sharedPath)
	sharedExists := sharedErr == nil
	if sharedErr != nil && !os.IsNotExist(sharedErr) {
		return fmt.Errorf("检查共享源配置失败: %w", sharedErr)
	}

	var shared *config.Config
	if sharedExists {
		var err error
		shared, err = config.LoadShared(sharedPath)
		if err != nil {
			return fmt.Errorf("加载共享源配置失败: %w", err)
		}
	} else {
		if workspace.SharedSourcesMigrated {
			return fmt.Errorf("读取共享源配置失败: %w", sharedErr)
		}
		legacy, err := config.Load(legacyPath)
		if err != nil {
			return fmt.Errorf("加载旧版源配置失败: %w", err)
		}
		shared = config.NewSharedConfig(sharedPath, legacy)
	}

	changed := !sharedExists
	rewriteProjectConfigs := !workspace.SharedSourcesMigrated || !sharedExists
	// Adopting project-owned sources into the shared catalog is a one-time
	// migration step, so it is gated on the same condition that rewrites the
	// project configs. Repeating it on every boot re-adopts each project's
	// nodes.txt — a file owned and rewritten by subscription refreshes — as
	// manual inline nodes in shared.yaml. Those copies are then handed back to
	// every project on the next start, appearing as manual duplicates of the
	// real subscription nodes and accumulating on each run.
	adoptProjectSources := rewriteProjectConfigs
	knownURLs := make(map[string]struct{}, len(shared.Subscriptions))
	for _, rawURL := range shared.Subscriptions {
		knownURLs[rawURL] = struct{}{}
	}
	knownNodes := make(map[string]struct{}, len(shared.Nodes))
	for _, node := range shared.Nodes {
		if key := node.NodeKey(); key != "" {
			knownNodes[key] = struct{}{}
		}
	}

	for _, id := range workspace.SortedProjectIDs() {
		oldPath, err := workspace.ProjectConfigPath(id)
		if err != nil {
			return err
		}
		if filepath.Clean(oldPath) == filepath.Clean(sharedPath) {
			oldPath = legacyPath
		}
		projectCfg, err := config.LoadReadOnly(oldPath)
		if err != nil {
			return fmt.Errorf("迁移共享配置时加载项目 %q 失败: %w", id, err)
		}
		if adoptProjectSources {
			for _, rawURL := range projectCfg.Subscriptions {
				if _, exists := knownURLs[rawURL]; exists {
					continue
				}
				knownURLs[rawURL] = struct{}{}
				shared.Subscriptions = append(shared.Subscriptions, rawURL)
				changed = true
			}
			for _, rawURL := range projectCfg.DisabledSubscriptions {
				if !containsString(shared.DisabledSubscriptions, rawURL) {
					shared.DisabledSubscriptions = append(shared.DisabledSubscriptions, rawURL)
					changed = true
				}
			}
			// The legacy layout had a single close list per project, so a
			// rule-driven close recorded there becomes a catalog-level one too.
			for _, rawURL := range projectCfg.AutoDisabledSubscriptions {
				if !containsString(shared.AutoDisabledSubscriptions, rawURL) {
					shared.AutoDisabledSubscriptions = append(shared.AutoDisabledSubscriptions, rawURL)
					changed = true
				}
			}
			// A project that participates in any subscription does not own its
			// nodes file: subscription refreshes rewrite nodes.txt wholesale. Only
			// nodes written by hand into the project YAML may become shared inline
			// nodes; adopting file-sourced ones would relabel subscription nodes as
			// manual. Judged per project so a subscription-free project keeps its
			// hand-maintained nodes file.
			subscriptionManaged := len(projectCfg.Subscriptions) > 0 ||
				len(projectCfg.SelectedSubscriptions) > 0 ||
				len(projectCfg.ExcludedSubscriptions) > 0
			for _, node := range projectCfg.Nodes {
				if node.Source == config.NodeSourceSubscription {
					continue
				}
				if subscriptionManaged && node.Source == config.NodeSourceFile {
					continue
				}
				key := node.NodeKey()
				if key == "" {
					continue
				}
				if _, exists := knownNodes[key]; exists {
					continue
				}
				knownNodes[key] = struct{}{}
				node.Source = config.NodeSourceInline
				node.SubscriptionURL = ""
				node.StateKey = ""
				node.Port = 0
				node.Username = ""
				node.Password = ""
				shared.Nodes = append(shared.Nodes, node)
				changed = true
			}
		}

		targetPath, err := workspace.NewProjectConfigPath(id)
		if err != nil {
			return err
		}
		if rewriteProjectConfigs || filepath.Clean(oldPath) != filepath.Clean(targetPath) || !fileExists(targetPath) {
			if err := config.WriteRuntimeProjectConfig(targetPath, projectCfg); err != nil {
				return fmt.Errorf("写入已迁移项目 %q 的配置失败: %w", id, err)
			}
			changed = true
		}
		spec := workspace.Projects[id]
		newRef, relErr := filepath.Rel(workspace.RootDir(), targetPath)
		if relErr != nil {
			return fmt.Errorf("解析已迁移项目 %q 的路径失败: %w", id, relErr)
		}
		if spec.Config != newRef {
			spec.Config = newRef
			workspace.Projects[id] = spec
			changed = true
		}
	}

	if changed {
		if err := config.WriteSharedConfig(sharedPath, shared); err != nil {
			return fmt.Errorf("写入共享源配置失败: %w", err)
		}
	}
	workspace.SharedSourcesMigrated = true
	if changed || workspace.Persisted() {
		if err := workspace.Save(); err != nil {
			return fmt.Errorf("保存共享配置迁移标记失败: %w", err)
		}
	}
	return nil
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func appendUniqueString(values []string, value string) []string {
	if value == "" || containsString(values, value) {
		return values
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

func equalStringSlices(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func (r *Registry) DefaultProjectID() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.workspace.DefaultProject
}

func (r *Registry) SystemSettings() monitor.SystemSettings {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return monitor.SystemSettings{
		Management:  r.workspace.Management,
		Proxy:       r.workspace.Proxy,
		LatencyTest: r.workspace.LatencyTest,
		Log:         r.workspace.Log,
		UI: monitor.UISettings{
			RefreshInterval: r.workspace.UI.EffectiveRefreshInterval().String(),
		},
	}
}

// systemProxyURL resolves the workspace-wide proxy used by the subscription
// fallback. It returns an empty string while the proxy is disabled or not
// configured, so callers can treat "no proxy" and "proxy off" alike.
func (r *Registry) systemProxyURL() string {
	if r == nil {
		return ""
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.workspace.Proxy.EffectiveURL()
}

// probeTargetOverride resolves the workspace-wide latency target. An empty
// string means every project keeps its own probe.target.
func (r *Registry) probeTargetOverride() string {
	if r == nil {
		return ""
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.workspace.LatencyTest.EffectiveTarget()
}

// applyProbeTargetOverride lets the workspace-wide latency target win over a
// project's own probe.target. An empty value keeps the project's choice.
func (r *Registry) applyProbeTargetOverride(cfg *config.Config) {
	if cfg == nil {
		return
	}
	if target := r.probeTargetOverride(); target != "" {
		cfg.Probe.Target = target
	}
}

// applyProbeTargetToProjects hot-applies a new workspace latency target to every
// project that is currently running. Stopped projects pick it up on their next
// start, because the override is applied whenever their config is loaded.
func (r *Registry) applyProbeTargetToProjects(target string) {
	r.mu.RLock()
	runtimes := make(map[string]*Runtime, len(r.runtimes))
	for id, runtime := range r.runtimes {
		runtimes[id] = runtime
	}
	r.mu.RUnlock()
	for _, runtime := range runtimes {
		effective := target
		if effective == "" {
			// The override was switched off, so the project has to go back to the
			// value in its own project.yaml instead of keeping the old override.
			effective = r.projectOwnProbeTarget(runtime)
		}
		runtime.SetProbeTarget(effective)
	}
	if r.catalog != nil {
		// The catalog rebuilds its config from the workspace on reload, so a
		// reload is enough to move the global directory onto the new target.
		if err := r.catalog.ReloadIfRunning(); err != nil {
			log.Printf("[共享目录] 应用全局延迟测试链接失败: %v", err)
		}
	}
}

// projectOwnProbeTarget re-reads a project's own probe.target from disk. It is
// only needed when the workspace override is switched off and a running project
// must stop using the previously forced value.
func (r *Registry) projectOwnProbeTarget(runtime *Runtime) string {
	runtime.mu.RLock()
	path, shared, sharedMu := runtime.configPath, runtime.sharedCfg, runtime.sharedMu
	runtime.mu.RUnlock()
	if sharedMu != nil {
		sharedMu.RLock()
	}
	cfg, err := config.LoadProjectSettingsWithShared(path, shared)
	if sharedMu != nil {
		sharedMu.RUnlock()
	}
	if err != nil {
		log.Printf("重新读取项目 %q 的探测目标失败，回退到内置默认值: %v", runtime.id, err)
		return config.DefaultProbeTarget
	}
	return cfg.ProbeTargetOrDefault()
}

func (r *Registry) UpdateSystemSettings(ctx context.Context, settings monitor.SystemSettings) error {
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	return r.applySystemSettingsLocked(ctx, settings)
}

// applySystemSettingsLocked persists the workspace-wide settings. The caller
// must already hold catalogMu, which lets a bulk import reuse it without
// re-entering the non-reentrant mutex.
func (r *Registry) applySystemSettingsLocked(ctx context.Context, settings monitor.SystemSettings) error {
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	if strings.TrimSpace(settings.Management.Listen) == "" {
		return errors.New("管理服务监听地址不能为空")
	}
	if settings.Log.Output != "stdout" && settings.Log.Output != "file" {
		return errors.New("日志输出必须是 stdout 或 file")
	}
	proxy := config.SystemProxyConfig{
		Enabled: settings.Proxy.Enabled,
		URL:     strings.TrimSpace(settings.Proxy.URL),
	}
	if proxy.Enabled {
		if err := config.ValidateProxyURL(proxy.URL); err != nil {
			return err
		}
	}
	latencyTest := config.LatencyTestConfig{
		Enabled: settings.LatencyTest.Enabled,
		Target:  config.ResolveTestTarget(settings.LatencyTest.Target, settings.Proxy.LegacyTestTarget),
	}
	if err := config.ValidateProbeTarget(latencyTest.Target); err != nil {
		return err
	}
	// The dashboard refresh period is a display preference. An omitted value
	// keeps the stored setting; an out-of-range one is rejected instead of being
	// silently clamped, so the operator sees the typo.
	var uiInterval time.Duration
	uiProvided := false
	if raw := strings.TrimSpace(settings.UI.RefreshInterval); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("界面刷新间隔格式无效: %w", err)
		}
		if parsed < config.MinUIRefreshInterval || parsed > config.MaxUIRefreshInterval {
			return fmt.Errorf("界面刷新间隔必须在 %s 到 %s 之间", config.MinUIRefreshInterval, config.MaxUIRefreshInterval)
		}
		uiInterval = parsed
		uiProvided = true
	}
	r.mu.Lock()
	previousManagement := r.workspace.Management
	previousLog := r.workspace.Log
	previousProxy := r.workspace.Proxy
	previousLatency := r.workspace.LatencyTest
	previousUI := r.workspace.UI
	previousOverride := previousLatency.EffectiveTarget()
	r.workspace.Management.Listen = strings.TrimSpace(settings.Management.Listen)
	r.workspace.Management.Password = settings.Management.Password
	if settings.Management.Enabled != nil {
		r.workspace.Management.Enabled = settings.Management.Enabled
	}
	r.workspace.Proxy = proxy
	r.workspace.LatencyTest = latencyTest
	r.workspace.Log.Output = settings.Log.Output
	if settings.Log.File != "" {
		r.workspace.Log.File = settings.Log.File
	}
	if settings.Log.MaxSize > 0 {
		r.workspace.Log.MaxSize = settings.Log.MaxSize
	}
	if settings.Log.MaxBackups >= 0 {
		r.workspace.Log.MaxBackups = settings.Log.MaxBackups
	}
	if settings.Log.MaxAge >= 0 {
		r.workspace.Log.MaxAge = settings.Log.MaxAge
	}
	r.workspace.Log.Compress = settings.Log.Compress
	if uiProvided {
		r.workspace.UI.RefreshInterval = uiInterval
	}
	if err := r.workspace.Save(); err != nil {
		r.workspace.Management = previousManagement
		r.workspace.Log = previousLog
		r.workspace.Proxy = previousProxy
		r.workspace.LatencyTest = previousLatency
		r.workspace.UI = previousUI
		r.mu.Unlock()
		return err
	}
	r.mu.Unlock()

	if target := latencyTest.EffectiveTarget(); target != previousOverride {
		r.applyProbeTargetToProjects(target)
	}
	return nil
}

// StartAutostartProjects starts projects deterministically. A failed project is
// recorded but does not prevent the control plane or other projects starting.
// Projects the operator left stopped are skipped so a restart reproduces the
// previous runtime state.
func (r *Registry) StartAutostartProjects() {
	r.mu.RLock()
	ids := r.workspace.SortedProjectIDs()
	specs := make(map[string]config.ProjectSpec, len(ids))
	for _, id := range ids {
		specs[id] = r.workspace.Projects[id]
	}
	r.mu.RUnlock()
	for _, id := range ids {
		spec := specs[id]
		if !spec.ShouldAutostart() {
			continue
		}
		if err := r.StartProject(r.parentCtx, id); err != nil {
			log.Printf("[项目:%s] 启动失败: %v", id, err)
		}
	}
}

func (r *Registry) ListProjects() []monitor.ProjectSummary {
	r.mu.RLock()
	ids := make([]string, 0, len(r.workspace.Projects))
	for id := range r.workspace.Projects {
		ids = append(ids, id)
	}
	defaultID := r.workspace.DefaultProject
	specs := make(map[string]config.ProjectSpec, len(ids))
	runtimes := make(map[string]*Runtime, len(ids))
	for _, id := range ids {
		specs[id] = r.workspace.Projects[id]
		runtimes[id] = r.runtimes[id]
	}
	r.mu.RUnlock()
	sort.Slice(ids, func(i, j int) bool {
		if ids[i] == defaultID {
			return true
		}
		if ids[j] == defaultID {
			return false
		}
		return ids[i] < ids[j]
	})
	result := make([]monitor.ProjectSummary, 0, len(ids))
	for _, id := range ids {
		result = append(result, r.projectSummary(id, specs[id], runtimes[id]))
	}
	return result
}

func (r *Registry) ProjectHealthSummaries() []monitor.ProjectHealthSummary {
	r.mu.RLock()
	ids := make([]string, 0, len(r.workspace.Projects))
	specs := make(map[string]config.ProjectSpec, len(r.workspace.Projects))
	runtimes := make(map[string]*Runtime, len(r.workspace.Projects))
	for id, spec := range r.workspace.Projects {
		ids = append(ids, id)
		specs[id] = spec
		runtimes[id] = r.runtimes[id]
	}
	r.mu.RUnlock()
	sort.Strings(ids)

	result := make([]monitor.ProjectHealthSummary, 0, len(ids))
	for _, id := range ids {
		name := strings.TrimSpace(specs[id].Name)
		if name == "" {
			name = id
		}
		health := monitor.ProjectHealthSummary{ID: id, Name: name, Status: string(StatusStopped)}
		runtime := runtimes[id]
		if runtime == nil {
			result = append(result, health)
			continue
		}
		status, _, _ := runtime.Status()
		health.Status = string(status)
		cfg := runtime.Config()
		if cfg == nil {
			// Keep the global dashboard useful for stopped projects as well.
			// Their runtime has no live config, so read the project file without
			// mutating runtime state or the persisted configuration.
			if runtime.sharedMu != nil {
				runtime.sharedMu.RLock()
			}
			if loaded, err := config.LoadProjectReadOnlyWithShared(runtime.configPath, runtime.sharedCfg); err == nil {
				cfg = loaded
			}
			if runtime.sharedMu != nil {
				runtime.sharedMu.RUnlock()
			}
		}
		if cfg != nil {
			health.NodeCount = len(cfg.Nodes)
		}
		if mgr := runtime.MonitorManager(); mgr != nil {
			snapshots := mgr.SnapshotVisible()
			// Prefer the live inventory so restored subscription nodes and manual
			// nodes are both reflected in the global total.
			health.NodeCount = len(snapshots)
			health.MonitoredNodes = len(snapshots)
			for _, snapshot := range snapshots {
				if snapshot.InitialCheckDone && snapshot.Available && !snapshot.Blacklisted && !snapshot.Quarantined {
					health.HealthyNodes++
				}
			}
			if health.MonitoredNodes > 0 {
				health.HealthRate = float64(health.HealthyNodes) / float64(health.MonitoredNodes) * 100
			}
		}
		result = append(result, health)
	}
	return result
}

func (r *Registry) ProjectPortHints() monitor.ProjectPortHints {
	owners, recommended := r.ports.CreationHints()

	r.mu.RLock()
	names := make(map[string]string, len(r.workspace.Projects))
	for id, spec := range r.workspace.Projects {
		name := strings.TrimSpace(spec.Name)
		if name == "" {
			name = id
		}
		names[id] = name
	}
	r.mu.RUnlock()

	portsByProject := make(map[string][]uint16)
	for port, owner := range owners {
		// Creation hints are for choosing project ports. The management service
		// port is a host-level detail and is shown only in the system port view.
		if owner.Project == "__control__" || owner.Project == sharedCatalogID {
			continue
		}
		portsByProject[owner.Project] = append(portsByProject[owner.Project], port)
	}
	ids := make([]string, 0, len(portsByProject))
	for id := range portsByProject {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		if ids[i] == "__control__" {
			return true
		}
		if ids[j] == "__control__" {
			return false
		}
		if names[ids[i]] == names[ids[j]] {
			return ids[i] < ids[j]
		}
		return names[ids[i]] < names[ids[j]]
	})

	occupied := make([]monitor.ProjectPortUsage, 0, len(ids))
	for _, id := range ids {
		ports := portsByProject[id]
		sort.Slice(ports, func(i, j int) bool { return ports[i] < ports[j] })
		ranges := make([]monitor.ProjectPortRange, 0, len(ports))
		for _, port := range ports {
			last := len(ranges) - 1
			if last >= 0 && uint32(ranges[last].End)+1 == uint32(port) {
				ranges[last].End = port
				continue
			}
			ranges = append(ranges, monitor.ProjectPortRange{Start: port, End: port})
		}
		name := names[id]
		if id == "__control__" {
			name = "系统管理"
		} else if name == "" {
			name = id
		}
		occupied = append(occupied, monitor.ProjectPortUsage{
			ProjectID: id, ProjectName: name, Ranges: ranges,
		})
	}

	return monitor.ProjectPortHints{
		Occupied: occupied,
		Recommended: monitor.ProjectPortRecommendations{
			ListenerPort:  recommended.ListenerPort,
			MultiPortBase: recommended.MultiPortBase,
			StickyPort:    recommended.StickyPort,
		},
	}
}

func (r *Registry) projectSummary(id string, spec config.ProjectSpec, runtime *Runtime) monitor.ProjectSummary {
	summary := monitor.ProjectSummary{
		ID:           id,
		Name:         spec.Name,
		Enabled:      spec.Enabled,
		Autostart:    spec.Autostart,
		Status:       string(StatusStopped),
		ConfigPath:   spec.Config,
		ClashAPIPort: spec.ClashAPIPort,
	}
	if runtime == nil {
		return summary
	}
	status, lastError, startedAt := runtime.Status()
	summary.Status = string(status)
	summary.LastError = lastError
	summary.StartedAt = startedAt
	cfg := runtime.Config()
	if cfg == nil {
		// Stopped projects still need a useful configuration preview in the
		// management page without updating their persisted port mapping.
		if runtime.sharedMu != nil {
			runtime.sharedMu.RLock()
		}
		if loaded, err := config.LoadProjectReadOnlyWithShared(runtime.configPath, runtime.sharedCfg); err == nil {
			cfg = loaded
		}
		if runtime.sharedMu != nil {
			runtime.sharedMu.RUnlock()
		}
	}
	if cfg != nil {
		// The workspace-wide latency target wins over the project's own value.
		// Mirror it here so a stopped project still previews what it will use
		// and the panel can explain that the input is controlled elsewhere.
		probeOverride := r.probeTargetOverride()
		if probeOverride != "" {
			cfg.Probe.Target = probeOverride
		}
		summary.Mode = cfg.Mode
		summary.ListenerAddress = cfg.Listener.Address
		summary.ListenerPort = cfg.Listener.Port
		summary.MultiPortAddress = cfg.MultiPort.Address
		summary.MultiPortBase = cfg.MultiPort.BasePort
		summary.NodeCount = len(cfg.Nodes)
		summary.SubscriptionCount = len(cfg.Subscriptions)
		if summary.ClashAPIPort == 0 {
			summary.ClashAPIPort = cfg.ClashAPIPort
		}
		summary.Settings = runtimeSettings(cfg)
		summary.Settings.Probe.GlobalOverride = probeOverride != ""
	} else if mgr := runtime.MonitorManager(); mgr != nil {
		summary.NodeCount = len(mgr.Snapshot())
	}
	summary.MonitoredNodeCount = summary.NodeCount
	if mgr := runtime.MonitorManager(); mgr != nil {
		snapshots := mgr.SnapshotVisible()
		summary.MonitoredNodeCount = len(snapshots)
		for _, snapshot := range snapshots {
			if snapshot.InitialCheckDone && snapshot.Available && !snapshot.Blacklisted && !snapshot.Quarantined {
				summary.HealthyNodeCount++
			}
		}
	}
	if summary.MonitoredNodeCount > 0 {
		summary.HealthRate = float64(summary.HealthyNodeCount) / float64(summary.MonitoredNodeCount) * 100
	}
	summary.Cooldown = r.cooldownSummary(cfg, runtime)
	return summary
}

// cooldownSummary merges the persisted policy with the live cool-down state so
// the management page can render the badge and the 冷却/释放 button from one
// payload, for running and stopped projects alike.
func (r *Registry) cooldownSummary(cfg *config.Config, runtime *Runtime) monitor.CooldownSummary {
	summary := monitor.CooldownSummary{}
	if cfg != nil {
		summary.Enabled = cfg.Cooldown.EnabledOrDefault()
		summary.Duration = cfg.Cooldown.DurationOrDefault().String()
	} else if runtime != nil {
		summary.Enabled = true
		summary.Duration = config.DefaultCooldownDuration.String()
	}
	if runtime == nil {
		return summary
	}
	status := runtime.CooldownStatus()
	summary.Active = status.Active
	summary.Manual = status.Manual
	summary.Since = status.Since
	summary.LastApplied = status.LastApplied
	if status.IdleFor > 0 {
		summary.IdleFor = status.IdleFor.Round(time.Second).String()
	}
	if status.Duration > 0 {
		summary.Duration = status.Duration.String()
	}
	return summary
}

func runtimeSettings(cfg *config.Config) monitor.ProjectRuntimeSettings {
	if cfg == nil {
		return monitor.ProjectRuntimeSettings{}
	}
	return monitor.ProjectRuntimeSettings{
		Mode:           cfg.Mode,
		ExternalIP:     cfg.ExternalIP,
		SkipCertVerify: cfg.SkipCertVerify,
		Listener: monitor.ProjectListenerSettings{
			Address: cfg.Listener.Address, Port: cfg.Listener.Port,
			Username: cfg.Listener.Username, Password: cfg.Listener.Password,
		},
		MultiPort: monitor.ProjectMultiPortSettings{
			Address: cfg.MultiPort.Address, BasePort: cfg.MultiPort.BasePort,
			ReserveCount: cfg.MultiPort.ReserveCount, UsedCount: len(cfg.Nodes),
			Username: cfg.MultiPort.Username, Password: cfg.MultiPort.Password,
		},
		Pool: monitor.ProjectPoolSettings{
			Mode: cfg.Pool.Mode, FailureThreshold: cfg.Pool.FailureThreshold,
			BlacklistDuration: cfg.Pool.BlacklistDuration.String(),
			RetryEnabled:      cfg.Pool.RetryEnabledOrDefault(), RetryAttempts: cfg.Pool.RetryAttempts,
		},
		Sticky: monitor.ProjectStickySettings{Enabled: cfg.Sticky.Enabled, Port: cfg.Sticky.Port},
		Probe: monitor.ProjectProbeSettings{
			Target: cfg.ProbeTargetOrDefault(), Interval: cfg.ProbeIntervalOrDefault().String(),
			Timeout: cfg.ProbeTimeoutOrDefault().String(), Concurrency: cfg.ProbeConcurrencyOrDefault(),
		},
		Cooldown: monitor.ProjectCooldownSettings{
			Enabled:  cfg.Cooldown.EnabledOrDefault(),
			Duration: cfg.Cooldown.DurationOrDefault().String(),
		},
		SubscriptionRefresh: monitor.ProjectSubscriptionSettings{
			Enabled: cfg.SubscriptionRefresh.Enabled, Interval: cfg.SubscriptionRefresh.Interval.String(),
		},
		SelectedSubscriptions:         append([]string(nil), cfg.SelectedSubscriptions...),
		ExcludedSubscriptions:         append([]string(nil), cfg.ExcludedSubscriptions...),
		SubscriptionPriorityOverrides: config.CloneSubscriptionPriorityOverrides(cfg.SubscriptionPriorityOverrides),
		NodePriorityOverrides:         config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides),
		ExcludedNodes:                 append([]string(nil), cfg.ExcludedNodes...),
	}
}

func (r *Registry) Project(id string) (monitor.ProjectBinding, error) {
	r.mu.RLock()
	spec, ok := r.workspace.Projects[id]
	runtime := r.runtimes[id]
	r.mu.RUnlock()
	if !ok || runtime == nil {
		return monitor.ProjectBinding{}, fmt.Errorf("%w: %s", ErrProjectNotFound, id)
	}
	status, lastError, _ := runtime.Status()
	if status != StatusRunning {
		if lastError != "" {
			return monitor.ProjectBinding{}, fmt.Errorf("项目 %q 当前状态为 %s: %s", id, status, lastError)
		}
		return monitor.ProjectBinding{}, fmt.Errorf("项目 %q 当前状态为 %s", id, status)
	}
	cfg := runtime.Config()
	mgr := runtime.MonitorManager()
	if cfg == nil || mgr == nil {
		return monitor.ProjectBinding{}, fmt.Errorf("项目 %q 的运行时尚未就绪", id)
	}
	return monitor.ProjectBinding{
		ID:                    id,
		Name:                  spec.Name,
		Config:                cfg,
		SharedConfig:          r.sharedCfg,
		SharedConfigMu:        r.sharedMu,
		Monitor:               mgr,
		NodeManager:           runtime.NodeManager(),
		SubscriptionRefresher: runtime.SubscriptionRefresher(),
		TrafficHistory:        runtime,
		LogBuffer:             runtime.LogBuffer(),
	}, nil
}

func (r *Registry) SharedCatalog() (monitor.ProjectBinding, error) {
	r.mu.RLock()
	catalog := r.catalog
	r.mu.RUnlock()
	if catalog == nil {
		return monitor.ProjectBinding{}, errors.New("共享目录未初始化")
	}
	binding, err := catalog.Binding()
	if err != nil {
		return monitor.ProjectBinding{}, err
	}
	binding.TrafficHistory = r
	return binding, nil
}

func (r *Registry) CreateProject(ctx context.Context, request monitor.ProjectCreateRequest) (monitor.ProjectSummary, error) {
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	id := strings.TrimSpace(request.ID)
	if err := config.ValidateProjectID(id); err != nil {
		return monitor.ProjectSummary{}, err
	}
	mode := strings.TrimSpace(request.Mode)
	if mode == "" {
		mode = "hybrid"
	}
	if mode == "multi_port" {
		mode = "multi-port"
	}
	if mode != "pool" && mode != "multi-port" && mode != "hybrid" {
		return monitor.ProjectSummary{}, fmt.Errorf("不支持的运行模式 %q", mode)
	}

	r.mu.Lock()
	if _, exists := r.workspace.Projects[id]; exists {
		r.mu.Unlock()
		return monitor.ProjectSummary{}, fmt.Errorf("项目 %q 已存在", id)
	}
	firstProject := len(r.workspace.Projects) == 0
	previousDefault := r.workspace.DefaultProject
	r.mu.Unlock()
	listenerPort := request.ListenerPort
	if listenerPort == 0 {
		var err error
		listenerPort, err = r.ports.NextAvailable(2323)
		if err != nil {
			return monitor.ProjectSummary{}, err
		}
	}
	multiPortBase := request.MultiPortBase
	if multiPortBase == 0 {
		var err error
		multiPortBase, err = r.ports.NextAvailable(24000)
		if err != nil {
			return monitor.ProjectSummary{}, err
		}
	}
	clashAPIPort, err := r.ports.NextAvailable(9092)
	if err != nil {
		return monitor.ProjectSummary{}, err
	}
	enabled := true
	if request.Enabled != nil {
		enabled = *request.Enabled
	}
	autostart := true
	if request.Autostart != nil {
		autostart = *request.Autostart
	}
	name := strings.TrimSpace(request.Name)
	if name == "" {
		name = id
	}

	projectCfg := defaultProjectConfig(mode, listenerPort, multiPortBase)
	projectCfg.ClashAPIPort = clashAPIPort
	// A new project inherits the workspace-wide latency target.
	r.applyProbeTargetOverride(projectCfg)
	if request.Settings != nil {
		settings := *request.Settings
		if settings.Listener.Port == 0 {
			settings.Listener.Port = listenerPort
		}
		if settings.MultiPort.BasePort == 0 {
			settings.MultiPort.BasePort = multiPortBase
		}
		if err := applyRuntimeSettings(projectCfg, settings); err != nil {
			return monitor.ProjectSummary{}, err
		}
	}
	if err := r.ports.Reserve(id, projectCfg); err != nil {
		return monitor.ProjectSummary{}, err
	}
	reserved := true
	defer func() {
		if reserved {
			r.ports.Release(id)
		}
	}()
	projectPath, err := r.workspace.NewProjectConfigPath(id)
	if err != nil {
		return monitor.ProjectSummary{}, err
	}
	if _, err := os.Stat(projectPath); err == nil {
		return monitor.ProjectSummary{}, fmt.Errorf("项目目录中已存在 %s", projectPath)
	} else if !os.IsNotExist(err) {
		return monitor.ProjectSummary{}, err
	}
	if err := config.WriteProjectConfig(projectPath, projectCfg); err != nil {
		return monitor.ProjectSummary{}, err
	}

	configRef := filepath.Join(r.workspace.ProjectsDir, id, "project.yaml")
	if firstProject {
		if relativePath, relErr := filepath.Rel(r.workspace.RootDir(), projectPath); relErr == nil {
			configRef = relativePath
		} else {
			configRef = projectPath
		}
	}
	spec := config.ProjectSpec{
		Name:         name,
		Enabled:      enabled,
		Autostart:    autostart,
		Config:       configRef,
		ClashAPIPort: clashAPIPort,
	}
	runtime := NewRuntime(r.parentCtx, id, projectPath, r.sharedPath, r.sharedCfg, r.sharedMu, clashAPIPort, r.ports,
		WithFetchCoordinator(r.fetchCoordinator),
		WithProbeCoordinator(r.probeCoordinator),
		WithSystemProxyURL(r.systemProxyURL),
		WithGlobalProbeTarget(r.probeTargetOverride),
	)
	runtime.SetManualCooldown(spec.ManualCooling())
	r.mu.Lock()
	r.workspace.Projects[id] = spec
	if firstProject {
		r.workspace.DefaultProject = id
	}
	r.runtimes[id] = runtime
	if err := r.workspace.Save(); err != nil {
		delete(r.workspace.Projects, id)
		delete(r.runtimes, id)
		r.workspace.DefaultProject = previousDefault
		r.mu.Unlock()
		return monitor.ProjectSummary{}, err
	}
	r.mu.Unlock()
	reserved = false

	if enabled && autostart {
		if ctx != nil {
			select {
			case <-ctx.Done():
				return r.projectSummary(id, spec, runtime), ctx.Err()
			default:
			}
		}
		if err := runtime.Start(); err != nil {
			log.Printf("[项目:%s] 已创建但启动失败: %v", id, err)
		}
	}
	return r.projectSummary(id, spec, runtime), r.catalog.reloadProjectProbes()
}

func defaultProjectConfig(mode string, listenerPort, multiPortBase uint16) *config.Config {
	enabled := false
	return &config.Config{
		Mode:     mode,
		LogLevel: "info",
		Listener: config.ListenerConfig{
			Address: "0.0.0.0",
			Port:    listenerPort,
		},
		MultiPort: config.MultiPortConfig{
			Address:      "0.0.0.0",
			BasePort:     multiPortBase,
			ReserveCount: 3000,
		},
		Pool: config.PoolConfig{
			Mode:              "latency",
			FailureThreshold:  3,
			BlacklistDuration: 30 * time.Minute,
			RetryAttempts:     3,
		},
		Sticky:     config.StickyConfig{Enabled: true},
		Management: config.ManagementConfig{Enabled: &enabled},
		Probe: config.ProbeConfig{
			Target:      config.DefaultProbeTarget,
			Interval:    time.Hour,
			Timeout:     config.DefaultProbeTimeout,
			Concurrency: 32,
		},
		Cooldown: config.CooldownConfig{
			Duration: config.DefaultCooldownDuration,
		},
		SubscriptionRefresh: config.SubscriptionRefreshConfig{
			Interval:           24 * time.Hour,
			Timeout:            30 * time.Second,
			HealthCheckTimeout: 2 * time.Minute,
			DrainTimeout:       30 * time.Second,
			MinAvailableNodes:  1,
			FetchConcurrency:   16,
		},
		SkipCertVerify: true,
		Log:            config.LogConfig{Output: "stdout"},
		NodesFile:      "nodes.txt",
		Nodes:          []config.NodeConfig{},
	}
}

func (r *Registry) UpdateProject(ctx context.Context, id string, request monitor.ProjectUpdateRequest) (monitor.ProjectSummary, error) {
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	r.mu.RLock()
	spec, ok := r.workspace.Projects[id]
	runtime := r.runtimes[id]
	r.mu.RUnlock()
	if !ok || runtime == nil {
		return monitor.ProjectSummary{}, fmt.Errorf("%w: %s", ErrProjectNotFound, id)
	}
	previous := spec
	if request.Name != nil {
		name := strings.TrimSpace(*request.Name)
		if name == "" {
			return monitor.ProjectSummary{}, errors.New("项目名称不能为空")
		}
		spec.Name = name
	}
	if request.Enabled != nil {
		spec.Enabled = *request.Enabled
	}
	if request.Autostart != nil {
		spec.Autostart = *request.Autostart
	}

	var nextCfg, previousCfg *config.Config
	if request.Settings != nil {
		if runtime.sharedMu != nil {
			runtime.sharedMu.RLock()
		}
		cfg, err := config.LoadProjectSettingsWithShared(runtime.configPath, runtime.sharedCfg)
		if runtime.sharedMu != nil {
			runtime.sharedMu.RUnlock()
		}
		if err != nil {
			return monitor.ProjectSummary{}, fmt.Errorf("加载项目设置失败: %w", err)
		}
		previousCopy := *cfg
		previousCfg = &previousCopy
		previousCfg.ClashAPIPort = runtime.clashAPIPort
		// Remember the project's own probe.target. While the workspace override is
		// active, an unrelated settings save (interval, concurrency, …) must not
		// overwrite it: the panel locks that input, so the stored value is the only
		// record of what this project should dial once the override is switched off.
		ownProbeTarget := cfg.Probe.Target
		if err := applyRuntimeSettings(cfg, *request.Settings); err != nil {
			return monitor.ProjectSummary{}, err
		}
		if r.probeTargetOverride() != "" {
			cfg.Probe.Target = ownProbeTarget
		}
		cfg.ClashAPIPort = runtime.clashAPIPort
		if err := r.ports.Reserve(id, cfg); err != nil {
			return monitor.ProjectSummary{}, err
		}
		nextCfg = cfg
		if err := nextCfg.SaveSettings(); err != nil {
			rollbackErr := r.ports.Reserve(id, previousCfg)
			return monitor.ProjectSummary{}, errors.Join(fmt.Errorf("保存项目设置失败: %w", err), rollbackErr)
		}
	}

	r.mu.Lock()
	r.workspace.Projects[id] = spec
	if err := r.workspace.Save(); err != nil {
		r.workspace.Projects[id] = previous
		r.mu.Unlock()
		if previousCfg != nil {
			restoreSettingsErr := previousCfg.SaveSettings()
			restorePortsErr := r.ports.Reserve(id, previousCfg)
			return monitor.ProjectSummary{}, errors.Join(err, restoreSettingsErr, restorePortsErr)
		}
		return monitor.ProjectSummary{}, err
	}
	r.mu.Unlock()

	if request.Enabled != nil && previous.Enabled != spec.Enabled {
		if !*request.Enabled {
			if err := runtime.Stop(); err != nil {
				return r.projectSummary(id, spec, runtime), err
			}
			r.persistProjectRunning(id, false)
		} else if spec.Autostart {
			if err := runtime.Start(); err != nil {
				return r.projectSummary(id, spec, runtime), err
			}
			r.persistProjectRunning(id, true)
		}
	} else if request.Settings != nil {
		status, _, _ := runtime.Status()
		if status == StatusRunning {
			if err := runtime.Restart(); err != nil {
				return r.projectSummary(id, spec, runtime), err
			}
		}
	}
	if request.Settings != nil {
		return r.projectSummary(id, spec, runtime), r.catalog.reloadProjectProbes()
	}
	return r.projectSummary(id, spec, runtime), nil
}

func applyRuntimeSettings(cfg *config.Config, settings monitor.ProjectRuntimeSettings) error {
	if cfg == nil {
		return errors.New("项目配置不能为空")
	}
	mode := strings.TrimSpace(settings.Mode)
	if mode == "multi_port" {
		mode = "multi-port"
	}
	if mode != "pool" && mode != "multi-port" && mode != "hybrid" {
		return fmt.Errorf("不支持的运行模式 %q", settings.Mode)
	}
	if (mode == "pool" || mode == "hybrid") && settings.Listener.Port == 0 {
		return errors.New("pool 和 hybrid 模式必须设置监听端口")
	}
	if (mode == "multi-port" || mode == "hybrid") && settings.MultiPort.BasePort == 0 {
		return errors.New("multi-port 和 hybrid 模式必须设置多端口起始端口")
	}
	blacklist, err := time.ParseDuration(strings.TrimSpace(settings.Pool.BlacklistDuration))
	if err != nil || blacklist <= 0 {
		return errors.New("拉黑时长必须是正数")
	}
	probeInterval, err := time.ParseDuration(strings.TrimSpace(settings.Probe.Interval))
	if err != nil || probeInterval <= 0 {
		return errors.New("探测间隔必须是正数")
	}
	probeTimeout, err := time.ParseDuration(strings.TrimSpace(settings.Probe.Timeout))
	if err != nil {
		return errors.New("探测超时格式无效")
	}
	if err := config.ValidateProbeTimeout(probeTimeout); err != nil {
		return err
	}
	subInterval, err := time.ParseDuration(strings.TrimSpace(settings.SubscriptionRefresh.Interval))
	if err != nil || subInterval < 5*time.Minute {
		return errors.New("订阅刷新间隔不能小于 5 分钟")
	}
	if settings.Probe.Concurrency <= 0 || settings.Probe.Concurrency > 1024 {
		return errors.New("探测并发数必须在 1 到 1024 之间")
	}
	// An empty cool-down duration keeps the built-in default so older payloads
	// (which do not carry the section) cannot fail an unrelated settings save.
	cooldownDuration := config.DefaultCooldownDuration
	if raw := strings.TrimSpace(settings.Cooldown.Duration); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return errors.New("冷却时长格式无效，示例：1h、90m")
		}
		if parsed <= 0 {
			return errors.New("冷却时长必须是正数")
		}
		cooldownDuration = parsed
	}
	if settings.Cooldown.Enabled {
		if err := config.ValidateCooldownDuration(cooldownDuration); err != nil {
			return err
		}
	}
	if settings.Pool.FailureThreshold <= 0 || settings.Pool.RetryAttempts <= 0 {
		return errors.New("节点池阈值必须是正数")
	}
	cfg.Mode = mode
	cfg.ExternalIP = strings.TrimSpace(settings.ExternalIP)
	cfg.SkipCertVerify = settings.SkipCertVerify
	cfg.Listener.Address = strings.TrimSpace(settings.Listener.Address)
	cfg.Listener.Port = settings.Listener.Port
	cfg.Listener.Username = settings.Listener.Username
	cfg.Listener.Password = settings.Listener.Password
	cfg.MultiPort.Address = strings.TrimSpace(settings.MultiPort.Address)
	cfg.MultiPort.BasePort = settings.MultiPort.BasePort
	cfg.MultiPort.ReserveCount = settings.MultiPort.ReserveCount
	if cfg.MultiPort.ReserveCount == 0 {
		cfg.MultiPort.ReserveCount = 3000
	}
	cfg.MultiPort.Username = settings.MultiPort.Username
	cfg.MultiPort.Password = settings.MultiPort.Password
	cfg.Pool.Mode = strings.TrimSpace(settings.Pool.Mode)
	cfg.Pool.FailureThreshold = settings.Pool.FailureThreshold
	cfg.Pool.BlacklistDuration = blacklist
	cfg.Pool.RetryEnabled = &settings.Pool.RetryEnabled
	cfg.Pool.RetryAttempts = settings.Pool.RetryAttempts
	cfg.Sticky.Enabled = settings.Sticky.Enabled
	cfg.Sticky.Port = settings.Sticky.Port
	cfg.Probe.Target = strings.TrimSpace(settings.Probe.Target)
	cfg.Probe.Interval = probeInterval
	cfg.Probe.Timeout = probeTimeout
	cfg.Probe.Concurrency = settings.Probe.Concurrency
	cooldownEnabled := settings.Cooldown.Enabled
	cfg.Cooldown.Enabled = &cooldownEnabled
	cfg.Cooldown.Duration = cooldownDuration
	cfg.SubscriptionRefresh.Enabled = settings.SubscriptionRefresh.Enabled
	cfg.SubscriptionRefresh.Interval = subInterval
	if settings.SelectedSubscriptions != nil {
		cfg.SelectedSubscriptions = append([]string(nil), settings.SelectedSubscriptions...)
	}
	if settings.ExcludedSubscriptions != nil {
		cfg.ExcludedSubscriptions = append([]string(nil), settings.ExcludedSubscriptions...)
	}
	if settings.SubscriptionPriorityOverrides != nil {
		for rawURL, priority := range settings.SubscriptionPriorityOverrides {
			if strings.TrimSpace(rawURL) == "" || priority < 0 {
				return errors.New("订阅优先级必须是非负整数")
			}
		}
		cfg.SubscriptionPriorityOverrides = config.CloneSubscriptionPriorityOverrides(settings.SubscriptionPriorityOverrides)
	}
	if settings.NodePriorityOverrides != nil {
		for nodeID, priority := range settings.NodePriorityOverrides {
			if strings.TrimSpace(nodeID) == "" || priority < 0 {
				return errors.New("节点优先级必须是非负整数")
			}
		}
		cfg.NodePriorityOverrides = config.CloneNodePriorityOverrides(settings.NodePriorityOverrides)
	}
	if settings.ExcludedNodes != nil {
		cfg.ExcludedNodes = append([]string(nil), settings.ExcludedNodes...)
	}
	return nil
}

// DeleteProject removes a project from the catalog while retaining its files.
// It preserves the original API for callers that do not opt into data deletion.
func (r *Registry) DeleteProject(ctx context.Context, id string) error {
	_, err := r.DeleteProjectWithData(ctx, id, false)
	return err
}

func (r *Registry) DeleteProjectWithData(ctx context.Context, id string, deleteData bool) (monitor.ProjectDeleteResult, error) {
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	result := monitor.ProjectDeleteResult{ProjectID: id, DataRetained: !deleteData}
	r.mu.RLock()
	defaultID := r.workspace.DefaultProject
	runtime, ok := r.runtimes[id]
	r.mu.RUnlock()
	if !ok {
		return result, fmt.Errorf("%w: %s", ErrProjectNotFound, id)
	}
	var dataDir string
	if deleteData {
		expectedConfigPath, err := r.workspace.NewProjectConfigPath(id)
		if err != nil {
			return result, err
		}
		actualConfigPath, err := filepath.Abs(runtime.configPath)
		if err != nil {
			return result, fmt.Errorf("解析项目配置路径失败: %w", err)
		}
		expectedConfigPath, err = filepath.Abs(expectedConfigPath)
		if err != nil {
			return result, fmt.Errorf("解析受管项目路径失败: %w", err)
		}
		if filepath.Clean(actualConfigPath) != filepath.Clean(expectedConfigPath) {
			return result, fmt.Errorf("拒绝删除受管路径 %q 之外的项目数据", expectedConfigPath)
		}
		dataDir = filepath.Dir(expectedConfigPath)
		rootDir, err := filepath.Abs(r.workspace.RootDir())
		if err != nil {
			return result, fmt.Errorf("解析工作区根目录失败: %w", err)
		}
		rel, err := filepath.Rel(rootDir, dataDir)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return result, fmt.Errorf("拒绝删除不安全的项目目录 %q", dataDir)
		}
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		default:
		}
	}
	status, _, _ := runtime.Status()
	wasRunning := status == StatusRunning
	if err := runtime.Stop(); err != nil {
		return result, err
	}

	r.mu.Lock()
	previous := r.workspace.Projects[id]
	previousDefault := r.workspace.DefaultProject
	delete(r.workspace.Projects, id)
	delete(r.runtimes, id)
	if len(r.workspace.Projects) == 0 {
		r.workspace.DefaultProject = ""
	} else if id == defaultID {
		ids := r.workspace.SortedProjectIDs()
		r.workspace.DefaultProject = ids[0]
	}
	if err := r.workspace.Save(); err != nil {
		r.workspace.Projects[id] = previous
		r.runtimes[id] = runtime
		r.workspace.DefaultProject = previousDefault
		r.mu.Unlock()
		var restartErr error
		if wasRunning {
			restartErr = runtime.Start()
		}
		return result, errors.Join(err, restartErr)
	}
	r.mu.Unlock()
	r.ports.Release(id)
	if err := r.catalog.reloadProjectProbes(); err != nil {
		result.Warning = fmt.Sprintf("更新全局探测链路失败: %v", err)
	}
	if deleteData {
		if err := os.RemoveAll(dataDir); err != nil {
			result.DataRetained = true
			result.Warning = fmt.Sprintf("项目已从目录移除，但无法删除本地数据: %v", err)
			return result, nil
		}
		result.DataDeleted = true
		result.DataRetained = false
	}
	if r.isEmpty() && r.catalog != nil {
		if err := r.catalog.Start(); err != nil {
			result.Warning = strings.TrimSpace(strings.Join([]string{result.Warning, fmt.Sprintf("共享目录运行时启动失败: %v", err)}, " "))
		}
	}
	return result, nil
}

func (r *Registry) isEmpty() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.workspace.Projects) == 0
}

func (r *Registry) StartProject(ctx context.Context, id string) error {
	r.mu.RLock()
	spec, ok := r.workspace.Projects[id]
	runtime := r.runtimes[id]
	r.mu.RUnlock()
	if !ok || runtime == nil {
		return fmt.Errorf("%w: %s", ErrProjectNotFound, id)
	}
	if !spec.Enabled {
		return fmt.Errorf("项目 %q 已禁用", id)
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	if err := runtime.Start(); err != nil {
		return err
	}
	// An explicit start opens a fresh usage window: the operator just switched
	// the project on, so it must not be treated as idle since the last time an
	// application used it.
	runtime.ResetIdleTimer()
	r.persistProjectRunning(id, true)
	return nil
}

// CooldownProject parks a project by hand: automatic node probing stops until
// the operator releases it or a new application uses the project.
func (r *Registry) CooldownProject(ctx context.Context, id string) error {
	return r.setManualCooldown(ctx, id, true)
}

// ReleaseProject clears a manual cool-down and resumes automatic probing.
func (r *Registry) ReleaseProject(ctx context.Context, id string) error {
	return r.setManualCooldown(ctx, id, false)
}

func (r *Registry) setManualCooldown(ctx context.Context, id string, active bool) error {
	r.mu.RLock()
	_, ok := r.workspace.Projects[id]
	runtime := r.runtimes[id]
	r.mu.RUnlock()
	if !ok || runtime == nil {
		return fmt.Errorf("%w: %s", ErrProjectNotFound, id)
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	// Persist first so a crash between the two steps cannot leave a project
	// parked in memory but not on disk; the live runtime is then told either way
	// so the WebUI reflects the operator's click immediately.
	r.persistProjectCooldown(id, active)
	runtime.SetManualCooldown(active)
	return nil
}

// persistProjectCooldown records an operator-triggered cool-down in
// projects.yaml, mirroring persistProjectRunning: only a real change is written
// so toggling back to the default never rewrites the workspace file.
func (r *Registry) persistProjectCooldown(id string, active bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	spec, ok := r.workspace.Projects[id]
	if !ok || spec.ManualCooling() == active || !r.workspace.Persisted() {
		return
	}
	previous := spec
	value := active
	spec.ManualCooldown = &value
	r.workspace.Projects[id] = spec
	if err := r.workspace.Save(); err != nil {
		r.workspace.Projects[id] = previous
		log.Printf("[项目:%s] 保存冷却状态失败: %v", id, err)
	}
}

func (r *Registry) StopProject(ctx context.Context, id string) error {
	r.mu.RLock()
	runtime, ok := r.runtimes[id]
	r.mu.RUnlock()
	if !ok || runtime == nil {
		return fmt.Errorf("%w: %s", ErrProjectNotFound, id)
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	if err := runtime.Stop(); err != nil {
		return err
	}
	r.persistProjectRunning(id, false)
	return nil
}

// persistProjectRunning records an explicit start/stop in projects.yaml so the
// project comes back in the same state after a restart. The check compares the
// effective value (an unset field means running), so autostarting a project that
// predates the field never rewrites the workspace file: only a real state change
// is persisted.
func (r *Registry) persistProjectRunning(id string, running bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	spec, ok := r.workspace.Projects[id]
	if !ok || spec.DesiredRunning() == running || !r.workspace.Persisted() {
		return
	}
	previous := spec
	value := running
	spec.Running = &value
	r.workspace.Projects[id] = spec
	if err := r.workspace.Save(); err != nil {
		r.workspace.Projects[id] = previous
		log.Printf("[项目:%s] 保存运行状态失败: %v", id, err)
	}
}

func (r *Registry) ReloadProject(ctx context.Context, id string) error {
	r.mu.RLock()
	runtime, ok := r.runtimes[id]
	r.mu.RUnlock()
	if !ok || runtime == nil {
		return fmt.Errorf("%w: %s", ErrProjectNotFound, id)
	}
	return runtime.Reload(ctx)
}

// ReloadProjectSources rebuilds one running project from its persisted source
// selection and the latest shared catalog.
func (r *Registry) ReloadProjectSources(ctx context.Context, id string) error {
	r.mu.RLock()
	runtime, ok := r.runtimes[id]
	r.mu.RUnlock()
	if !ok || runtime == nil {
		return fmt.Errorf("%w: %s", ErrProjectNotFound, id)
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	if err := runtime.Restart(); err != nil {
		return err
	}
	return r.catalog.reloadProjectProbes()
}

// ReloadSharedSources restarts every running project so it picks up the latest
// standalone shared node and subscription definitions. Project state remains
// isolated in each project's own state database.
func (r *Registry) ReloadSharedSources(ctx context.Context) error {
	if err := r.reloadSharedConfigFromDisk(); err != nil {
		return err
	}
	r.mu.RLock()
	runtimes := make(map[string]*Runtime, len(r.runtimes))
	catalog := r.catalog
	for id, runtime := range r.runtimes {
		runtimes[id] = runtime
	}
	r.mu.RUnlock()
	ids := make([]string, 0, len(runtimes))
	for id := range runtimes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var reloadErrors []error
	for _, id := range ids {
		if ctx != nil {
			select {
			case <-ctx.Done():
				return errors.Join(append(reloadErrors, ctx.Err())...)
			default:
			}
		}
		status, _, _ := runtimes[id].Status()
		if status != StatusRunning {
			continue
		}
		if err := runtimes[id].Restart(); err != nil {
			reloadErrors = append(reloadErrors, fmt.Errorf("重新加载项目 %q 的共享源失败: %w", id, err))
		}
	}
	if catalog != nil {
		if err := catalog.ReloadIfRunning(); err != nil {
			reloadErrors = append(reloadErrors, fmt.Errorf("重新加载共享目录失败: %w", err))
		}
	}
	return errors.Join(reloadErrors...)
}

// ApplySharedSubscriptionMembership attaches a shared subscription to the
// projects listed in include and detaches it from those listed in exclude.
// Projects absent from both lists keep their current relationship, so callers
// can leave membership unspecified. Writes are all-or-nothing: a failure rolls
// back every project already saved in this call.
func (r *Registry) ApplySharedSubscriptionMembership(rawURL string, include, exclude []string) error {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" || (len(include) == 0 && len(exclude) == 0) {
		return nil
	}
	desired := make(map[string]bool, len(include)+len(exclude))
	for _, id := range exclude {
		if id = strings.TrimSpace(id); id != "" {
			desired[id] = false
		}
	}
	// Inclusion wins when an id appears in both lists.
	for _, id := range include {
		if id = strings.TrimSpace(id); id != "" {
			desired[id] = true
		}
	}
	if len(desired) == 0 {
		return nil
	}

	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	r.mu.RLock()
	runtimes := make(map[string]*Runtime, len(desired))
	for id := range desired {
		if runtime, ok := r.runtimes[id]; ok {
			runtimes[id] = runtime
		}
	}
	r.mu.RUnlock()

	ids := make([]string, 0, len(desired))
	for id := range desired {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	updates := make([]subscriptionReferenceUpdate, 0, len(ids))
	for _, id := range ids {
		runtime, ok := runtimes[id]
		if !ok {
			return fmt.Errorf("项目 %q 不存在", id)
		}
		cfg, err := config.LoadSettingsReadOnly(runtime.configPath)
		if err != nil {
			return fmt.Errorf("加载项目 %q 的订阅关联失败: %w", id, err)
		}
		before := *cfg
		before.Upstreams = cfg.Upstreams.Clone()
		before.SelectedSubscriptions = append([]string(nil), cfg.SelectedSubscriptions...)
		before.ExcludedSubscriptions = append([]string(nil), cfg.ExcludedSubscriptions...)
		before.SubscriptionPriorityOverrides = config.CloneSubscriptionPriorityOverrides(cfg.SubscriptionPriorityOverrides)
		selected := append([]string(nil), cfg.SelectedSubscriptions...)
		excluded := append([]string(nil), cfg.ExcludedSubscriptions...)
		if desired[id] {
			// An empty selection means "all subscriptions", so it already covers
			// this URL and must stay empty to keep inheriting future additions.
			if len(selected) > 0 {
				selected = appendUniqueString(selected, rawURL)
			}
			excluded = removeStringValue(excluded, rawURL)
		} else {
			selected = removeStringValue(selected, rawURL)
			excluded = appendUniqueString(excluded, rawURL)
		}
		if equalStringSlices(selected, cfg.SelectedSubscriptions) &&
			equalStringSlices(excluded, cfg.ExcludedSubscriptions) {
			continue
		}
		cfg.SelectedSubscriptions = selected
		cfg.ExcludedSubscriptions = excluded
		updates = append(updates, subscriptionReferenceUpdate{runtime: runtime, before: &before, after: cfg})
	}

	saved := make([]subscriptionReferenceUpdate, 0, len(updates))
	for _, update := range updates {
		if err := update.after.SaveSettings(); err != nil {
			rollbackErrors := []error{fmt.Errorf("保存项目订阅关联失败: %w", err)}
			for index := len(saved) - 1; index >= 0; index-- {
				if rollbackErr := saved[index].before.SaveSettings(); rollbackErr != nil {
					rollbackErrors = append(rollbackErrors, fmt.Errorf("回滚项目订阅关联失败: %w", rollbackErr))
				}
			}
			return errors.Join(rollbackErrors...)
		}
		saved = append(saved, update)
	}
	for _, update := range updates {
		update.runtime.setSubscriptionReferences(update.after.SelectedSubscriptions, update.after.ExcludedSubscriptions)
	}
	return nil
}

func (r *Registry) ApplySharedSubscriptionPriority(rawURL string, priority int, projectIDs []string) error {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" || len(projectIDs) == 0 {
		return nil
	}
	if priority < 0 {
		return errors.New("订阅优先级必须是非负整数")
	}
	return r.applyProjectPriorityOverrides(projectIDs, func(cfg *config.Config) {
		if cfg.SubscriptionPriorityOverrides == nil {
			cfg.SubscriptionPriorityOverrides = make(map[string]int)
		}
		if priority == 0 {
			delete(cfg.SubscriptionPriorityOverrides, rawURL)
		} else {
			cfg.SubscriptionPriorityOverrides[rawURL] = priority
		}
	})
}

// ApplySharedNodeMembership attaches a shared node to the projects listed in
// include and hides it from those listed in exclude by maintaining each
// project's excluded_nodes list. Projects absent from both lists keep their
// current relationship.
func (r *Registry) ApplySharedNodeMembership(nodeID string, include, exclude []string) error {
	return r.ApplySharedNodeMembershipMany([]string{nodeID}, include, exclude)
}

// ApplySharedNodeMembershipMany applies one scope decision to several shared
// nodes at once (manual add, batch import). Projects absent from both lists keep
// their current relationship. Writes are all-or-nothing: a failure rolls back
// every project already saved in this call.
func (r *Registry) ApplySharedNodeMembershipMany(nodeIDs []string, include, exclude []string) error {
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	return r.applySharedNodeMembershipMany(nodeIDs, include, exclude)
}

func (r *Registry) ApplySharedNodePriorities(nodeIDs []string, priority int, inherit bool, projectIDs []string) error {
	nodeIDs = normalizeNodeIDs(nodeIDs)
	if len(nodeIDs) == 0 || len(projectIDs) == 0 {
		return nil
	}
	if priority < 0 {
		return errors.New("节点优先级必须是非负整数")
	}
	return r.applyProjectPriorityOverrides(projectIDs, func(cfg *config.Config) {
		if cfg.NodePriorityOverrides == nil {
			cfg.NodePriorityOverrides = make(map[string]int)
		}
		for _, nodeID := range nodeIDs {
			if inherit || priority == 0 {
				delete(cfg.NodePriorityOverrides, nodeID)
			} else {
				cfg.NodePriorityOverrides[nodeID] = priority
			}
		}
	})
}

func (r *Registry) applyProjectPriorityOverrides(projectIDs []string, mutate func(*config.Config)) error {
	ids := normalizeNodeIDs(projectIDs)
	if len(ids) == 0 {
		return nil
	}
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	r.mu.RLock()
	runtimes := make(map[string]*Runtime, len(ids))
	for _, id := range ids {
		if runtime, ok := r.runtimes[id]; ok {
			runtimes[id] = runtime
		}
	}
	r.mu.RUnlock()
	sort.Strings(ids)
	updates := make([]nodeReferenceUpdate, 0, len(ids))
	for _, id := range ids {
		runtime, ok := runtimes[id]
		if !ok {
			return fmt.Errorf("项目 %q 不存在", id)
		}
		cfg, err := config.LoadSettingsReadOnly(runtime.configPath)
		if err != nil {
			return fmt.Errorf("加载项目 %q 的节点优先级失败: %w", id, err)
		}
		before := *cfg
		before.NodePriorityOverrides = config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides)
		before.SubscriptionPriorityOverrides = config.CloneSubscriptionPriorityOverrides(cfg.SubscriptionPriorityOverrides)
		mutate(cfg)
		if equalPriorityMaps(before.NodePriorityOverrides, cfg.NodePriorityOverrides) && equalPriorityMaps(before.SubscriptionPriorityOverrides, cfg.SubscriptionPriorityOverrides) {
			continue
		}
		updates = append(updates, nodeReferenceUpdate{runtime: runtime, before: &before, after: cfg})
	}
	saved := make([]nodeReferenceUpdate, 0, len(updates))
	for _, update := range updates {
		if err := update.after.SaveSettings(); err != nil {
			rollbackErrors := []error{fmt.Errorf("保存项目优先级失败: %w", err)}
			for index := len(saved) - 1; index >= 0; index-- {
				if rollbackErr := saved[index].before.SaveSettings(); rollbackErr != nil {
					rollbackErrors = append(rollbackErrors, fmt.Errorf("回滚项目优先级失败: %w", rollbackErr))
				}
			}
			return errors.Join(rollbackErrors...)
		}
		saved = append(saved, update)
	}
	for _, update := range updates {
		update.runtime.setNodePriorityOverrides(update.after.NodePriorityOverrides)
		update.runtime.setSubscriptionPriorityOverrides(update.after.SubscriptionPriorityOverrides)
	}
	return nil
}

func equalPriorityMaps(left, right map[string]int) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}

// The caller holds catalogMu across membership and any staged upstream changes.
func (r *Registry) applySharedNodeMembershipMany(nodeIDs []string, include, exclude []string) error {
	nodeIDs = normalizeNodeIDs(nodeIDs)
	if len(nodeIDs) == 0 || (len(include) == 0 && len(exclude) == 0) {
		return nil
	}
	desired := make(map[string]bool, len(include)+len(exclude))
	for _, id := range exclude {
		if id = strings.TrimSpace(id); id != "" {
			desired[id] = false
		}
	}
	// Inclusion wins when an id appears in both lists.
	for _, id := range include {
		if id = strings.TrimSpace(id); id != "" {
			desired[id] = true
		}
	}
	if len(desired) == 0 {
		return nil
	}

	ids := make([]string, 0, len(desired))
	for id := range desired {
		ids = append(ids, id)
	}
	return r.applySharedNodeExclusions(ids, func(projectID string, excluded []string) []string {
		for _, nodeID := range nodeIDs {
			if desired[projectID] {
				excluded = removeStringValue(excluded, nodeID)
			} else {
				excluded = appendUniqueString(excluded, nodeID)
			}
		}
		return excluded
	})
}

// PruneSharedNodeMemberships removes node IDs from every project's excluded
// list. It runs after a node is deleted or its stable identity changes (URI
// edit), so stale exclusions do not linger.
func (r *Registry) PruneSharedNodeMemberships(nodeIDs []string) error {
	nodeIDs = normalizeNodeIDs(nodeIDs)
	if len(nodeIDs) == 0 {
		return nil
	}
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	r.mu.RLock()
	ids := make([]string, 0, len(r.runtimes))
	for id := range r.runtimes {
		ids = append(ids, id)
	}
	r.mu.RUnlock()
	return r.applySharedNodeExclusions(ids, func(_ string, excluded []string) []string {
		for _, nodeID := range nodeIDs {
			excluded = removeStringValue(excluded, nodeID)
		}
		return excluded
	})
}

// RewriteSharedNodePriorityReferences migrates project-level node priority
// overrides when a shared node's stable identity changes or is deleted.
func (r *Registry) RewriteSharedNodePriorityReferences(oldID, newID string) error {
	oldID = strings.TrimSpace(oldID)
	newID = strings.TrimSpace(newID)
	if oldID == "" || oldID == newID {
		return nil
	}
	return r.rewriteSharedNodePriorityReferences(map[string]string{oldID: newID})
}

func (r *Registry) PruneSharedNodePriorityOverrides(nodeIDs []string) error {
	references := make(map[string]string, len(nodeIDs))
	for _, nodeID := range normalizeNodeIDs(nodeIDs) {
		references[nodeID] = ""
	}
	return r.rewriteSharedNodePriorityReferences(references)
}

func (r *Registry) rewriteSharedNodePriorityReferences(references map[string]string) error {
	if len(references) == 0 {
		return nil
	}

	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	r.mu.RLock()
	runtimes := make(map[string]*Runtime, len(r.runtimes))
	ids := make([]string, 0, len(r.runtimes))
	for id, runtime := range r.runtimes {
		runtimes[id] = runtime
		ids = append(ids, id)
	}
	r.mu.RUnlock()
	sort.Strings(ids)

	updates := make([]nodeReferenceUpdate, 0, len(ids))
	for _, id := range ids {
		runtime := runtimes[id]
		cfg, err := config.LoadSettingsReadOnly(runtime.configPath)
		if err != nil {
			return fmt.Errorf("加载项目 %q 的节点优先级覆盖失败: %w", id, err)
		}
		before := *cfg
		before.NodePriorityOverrides = config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides)
		changed := false
		for oldID, rawNewID := range references {
			priority, exists := cfg.NodePriorityOverrides[oldID]
			if !exists {
				continue
			}
			newID := strings.TrimSpace(rawNewID)
			if !changed {
				cfg.NodePriorityOverrides = config.CloneNodePriorityOverrides(cfg.NodePriorityOverrides)
			}
			delete(cfg.NodePriorityOverrides, oldID)
			if newID != "" {
				if _, alreadySet := cfg.NodePriorityOverrides[newID]; !alreadySet {
					cfg.NodePriorityOverrides[newID] = priority
				}
			}
			changed = true
		}
		if !changed {
			continue
		}
		updates = append(updates, nodeReferenceUpdate{runtime: runtime, before: &before, after: cfg})
	}

	saved := make([]nodeReferenceUpdate, 0, len(updates))
	for _, update := range updates {
		if err := update.after.SaveSettings(); err != nil {
			rollbackErrors := []error{fmt.Errorf("保存项目节点优先级覆盖失败: %w", err)}
			for index := len(saved) - 1; index >= 0; index-- {
				if rollbackErr := saved[index].before.SaveSettings(); rollbackErr != nil {
					rollbackErrors = append(rollbackErrors, fmt.Errorf("回滚项目节点优先级覆盖失败: %w", rollbackErr))
				}
			}
			return errors.Join(rollbackErrors...)
		}
		saved = append(saved, update)
	}
	for _, update := range updates {
		update.runtime.setNodePriorityOverrides(update.after.NodePriorityOverrides)
	}
	return nil
}

// NodeProjectIDs reports which projects currently inherit a shared node. A
// stopped project is read from disk; a running one uses its live config.
func (r *Registry) NodeProjectIDs(nodeID string) ([]string, error) {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return []string{}, nil
	}
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()

	r.mu.RLock()
	runtimes := make(map[string]*Runtime, len(r.runtimes))
	for id, runtime := range r.runtimes {
		runtimes[id] = runtime
	}
	r.mu.RUnlock()

	ids := make([]string, 0, len(runtimes))
	for id := range runtimes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		excluded, err := runtimes[id].excludedNodesSnapshot()
		if err != nil {
			return nil, fmt.Errorf("加载项目 %q 的节点关联失败: %w", id, err)
		}
		if !containsString(excluded, nodeID) {
			result = append(result, id)
		}
	}
	return result, nil
}

// applySharedNodeExclusions loads each selected project's config, applies
// mutate to excluded_nodes and saves the projects that changed. A save failure
// rolls back every project already written in this call.
func (r *Registry) applySharedNodeExclusions(projectIDs []string, mutate func(projectID string, excluded []string) []string) error {
	if len(projectIDs) == 0 {
		return nil
	}
	r.mu.RLock()
	runtimes := make(map[string]*Runtime, len(projectIDs))
	for _, id := range projectIDs {
		if runtime, ok := r.runtimes[id]; ok {
			runtimes[id] = runtime
		}
	}
	r.mu.RUnlock()

	ids := append([]string(nil), projectIDs...)
	sort.Strings(ids)

	updates := make([]nodeReferenceUpdate, 0, len(ids))
	for _, id := range ids {
		runtime, ok := runtimes[id]
		if !ok {
			return fmt.Errorf("项目 %q 不存在", id)
		}
		cfg, err := config.LoadSettingsReadOnly(runtime.configPath)
		if err != nil {
			return fmt.Errorf("加载项目 %q 的节点关联失败: %w", id, err)
		}
		before := *cfg
		before.ExcludedNodes = append([]string(nil), cfg.ExcludedNodes...)
		excluded := mutate(id, append([]string(nil), cfg.ExcludedNodes...))
		if excluded == nil {
			excluded = []string{}
		}
		changed := !equalStringSlices(excluded, cfg.ExcludedNodes)
		if !changed {
			continue
		}
		cfg.ExcludedNodes = excluded
		updates = append(updates, nodeReferenceUpdate{runtime: runtime, before: &before, after: cfg})
	}

	saved := make([]nodeReferenceUpdate, 0, len(updates))
	for _, update := range updates {
		if err := update.after.SaveSettings(); err != nil {
			rollbackErrors := []error{fmt.Errorf("保存项目节点关联失败: %w", err)}
			for index := len(saved) - 1; index >= 0; index-- {
				if rollbackErr := saved[index].before.SaveSettings(); rollbackErr != nil {
					rollbackErrors = append(rollbackErrors, fmt.Errorf("回滚项目节点关联失败: %w", rollbackErr))
				}
			}
			return errors.Join(rollbackErrors...)
		}
		saved = append(saved, update)
	}
	for _, update := range updates {
		update.runtime.setExcludedNodes(update.after.ExcludedNodes)
	}
	return nil
}

// normalizeNodeIDs trims values, drops blanks and removes duplicates while
// preserving the first-seen order.
func normalizeNodeIDs(nodeIDs []string) []string {
	seen := make(map[string]struct{}, len(nodeIDs))
	result := make([]string, 0, len(nodeIDs))
	for _, raw := range nodeIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, duplicate := seen[id]; duplicate {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result
}

type subscriptionReferenceUpdate struct {
	runtime *Runtime
	before  *config.Config
	after   *config.Config
}

type nodeReferenceUpdate struct {
	runtime *Runtime
	before  *config.Config
	after   *config.Config
}

func rewriteSubscriptionReference(values []string, oldURL, newURL string) ([]string, bool) {
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	changed := false
	for _, rawURL := range values {
		candidate := rawURL
		if rawURL == oldURL {
			changed = true
			candidate = newURL
		}
		if candidate == "" {
			continue
		}
		if _, duplicate := seen[candidate]; duplicate {
			changed = true
			continue
		}
		seen[candidate] = struct{}{}
		result = append(result, candidate)
	}
	return result, changed
}

// RewriteSharedSubscriptionReferences keeps every project's selection filters
// aligned when a shared subscription is renamed or deleted. An empty newURL
// removes the stale reference.
func (r *Registry) RewriteSharedSubscriptionReferences(oldURL, newURL string) error {
	oldURL = strings.TrimSpace(oldURL)
	newURL = strings.TrimSpace(newURL)
	if oldURL == "" || oldURL == newURL {
		return nil
	}

	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	r.mu.RLock()
	ids := make([]string, 0, len(r.runtimes))
	runtimes := make(map[string]*Runtime, len(r.runtimes))
	for id, runtime := range r.runtimes {
		ids = append(ids, id)
		runtimes[id] = runtime
	}
	r.mu.RUnlock()
	sort.Strings(ids)

	updates := make([]subscriptionReferenceUpdate, 0, len(ids))
	for _, id := range ids {
		runtime := runtimes[id]
		cfg, err := config.LoadSettingsReadOnly(runtime.configPath)
		if err != nil {
			return fmt.Errorf("加载项目 %q 的订阅关联失败: %w", id, err)
		}
		before := *cfg
		before.Upstreams = cfg.Upstreams.Clone()
		before.SelectedSubscriptions = append([]string(nil), cfg.SelectedSubscriptions...)
		before.ExcludedSubscriptions = append([]string(nil), cfg.ExcludedSubscriptions...)
		selected, selectedChanged := rewriteSubscriptionReference(cfg.SelectedSubscriptions, oldURL, newURL)
		excluded, excludedChanged := rewriteSubscriptionReference(cfg.ExcludedSubscriptions, oldURL, newURL)
		if newURL == "" && len(cfg.SelectedSubscriptions) > 0 && len(selected) == 0 {
			if r.sharedMu != nil {
				r.sharedMu.RLock()
			}
			for _, configuredURL := range r.sharedCfg.Subscriptions {
				if !containsString(excluded, configuredURL) {
					excluded = append(excluded, configuredURL)
					excludedChanged = true
				}
			}
			if r.sharedMu != nil {
				r.sharedMu.RUnlock()
			}
		}
		_, upstreamChanged := cfg.Upstreams.Subscriptions[oldURL]
		cfg.Upstreams = cfg.Upstreams.Clone()
		rewriteUpstreamSubscription(&cfg.Upstreams, oldURL, newURL)
		priorityOverride, hasPriorityOverride := cfg.SubscriptionPriorityOverrides[oldURL]
		priorityChanged := hasPriorityOverride
		if priorityChanged {
			cfg.SubscriptionPriorityOverrides = config.CloneSubscriptionPriorityOverrides(cfg.SubscriptionPriorityOverrides)
			delete(cfg.SubscriptionPriorityOverrides, oldURL)
			if newURL != "" {
				if _, alreadySet := cfg.SubscriptionPriorityOverrides[newURL]; !alreadySet {
					cfg.SubscriptionPriorityOverrides[newURL] = priorityOverride
				}
			}
		}
		if !selectedChanged && !excludedChanged && !upstreamChanged && !priorityChanged {
			continue
		}
		cfg.SelectedSubscriptions = selected
		cfg.ExcludedSubscriptions = excluded
		updates = append(updates, subscriptionReferenceUpdate{runtime: runtime, before: &before, after: cfg})
	}

	saved := make([]subscriptionReferenceUpdate, 0, len(updates))
	for _, update := range updates {
		if err := update.after.SaveSubscriptionRouting(); err != nil {
			rollbackErrors := []error{fmt.Errorf("保存项目订阅关联失败: %w", err)}
			for index := len(saved) - 1; index >= 0; index-- {
				if rollbackErr := saved[index].before.SaveSubscriptionRouting(); rollbackErr != nil {
					rollbackErrors = append(rollbackErrors, fmt.Errorf("回滚项目订阅关联失败: %w", rollbackErr))
				}
			}
			return errors.Join(rollbackErrors...)
		}
		saved = append(saved, update)
	}
	for _, update := range updates {
		update.runtime.setSubscriptionReferences(update.after.SelectedSubscriptions, update.after.ExcludedSubscriptions)
		update.runtime.setSubscriptionPriorityOverrides(update.after.SubscriptionPriorityOverrides)
	}
	return nil
}

// reloadSharedConfigFromDisk refreshes the shared catalog in place so all
// project runtimes and the global catalog keep the same pointer while
// subscription refreshes update nodes.txt.
func (r *Registry) reloadSharedConfigFromDisk() error {
	if r.sharedMu != nil {
		r.sharedMu.Lock()
		defer r.sharedMu.Unlock()
	}
	fresh, err := config.LoadShared(r.sharedPath)
	if err != nil {
		return err
	}
	if r.sharedCfg == nil {
		r.sharedCfg = fresh
		return nil
	}
	*r.sharedCfg = *fresh
	return nil
}

func (r *Registry) Close() error {
	r.mu.RLock()
	ids := make([]string, 0, len(r.runtimes))
	runtimes := make(map[string]*Runtime, len(r.runtimes))
	for id, runtime := range r.runtimes {
		ids = append(ids, id)
		runtimes[id] = runtime
	}
	r.mu.RUnlock()
	sort.Sort(sort.Reverse(sort.StringSlice(ids)))
	var firstErr error
	for _, id := range ids {
		if err := runtimes[id].Stop(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if r.catalog != nil {
		if err := r.catalog.Stop(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
