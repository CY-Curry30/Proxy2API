package project

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"

	"Proxy2API/internal/builder"
	"Proxy2API/internal/config"
	"Proxy2API/internal/monitor"
	"Proxy2API/internal/subscription"
)

func (r *Registry) upstreamRuntimes() map[string]*Runtime {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[string]*Runtime, len(r.runtimes))
	for id, runtime := range r.runtimes {
		result[id] = runtime
	}
	return result
}

func (r *Registry) UpstreamConfigurations() (map[string]config.UpstreamSettings, error) {
	result := make(map[string]config.UpstreamSettings)
	for id, runtime := range r.upstreamRuntimes() {
		policy, err := config.LoadUpstreams(runtime.configPath)
		if err != nil {
			return nil, fmt.Errorf("读取项目 %q 前置配置: %w", id, err)
		}
		result[id] = policy
	}
	return result, nil
}

// A running project owns its recovery database. Its active node snapshot also
// includes refreshes that have not yet reached the subscription cache.
func (r *Registry) upstreamProjectConfig(runtime *Runtime) (*config.Config, error) {
	runtime.mu.RLock()
	manager := runtime.boxMgr
	runtime.mu.RUnlock()
	if manager != nil {
		if cfg := manager.CurrentConfigSnapshot(); cfg != nil {
			return cfg, nil
		}
	}
	r.sharedMu.RLock()
	defer r.sharedMu.RUnlock()
	return config.LoadProjectReadOnlyWithShared(runtime.configPath, r.sharedCfg)
}

func (r *Registry) UpstreamCandidates(ctx context.Context) ([]monitor.UpstreamCandidate, error) {
	names := make(map[string]string)
	nodes := make(map[string]config.NodeConfig)
	add := func(list []config.NodeConfig) {
		for _, node := range list {
			nodes[node.StateID()] = node
		}
	}
	r.sharedMu.RLock()
	add(r.sharedCfg.Nodes)
	r.sharedMu.RUnlock()
	if r.catalog != nil {
		r.catalog.mu.RLock()
		manager, refresher := r.catalog.boxMgr, r.catalog.subView
		r.catalog.mu.RUnlock()
		if manager != nil {
			if cfg := manager.CurrentConfigSnapshot(); cfg != nil {
				add(cfg.Nodes)
			}
		}
		if refresher != nil {
			for _, sub := range refresher.Subscriptions() {
				names[sub.URL] = sub.Name
			}
		}
	}
	for _, runtime := range r.upstreamRuntimes() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if refresher := runtime.SubscriptionRefresher(); refresher != nil {
			for _, sub := range refresher.Subscriptions() {
				names[sub.URL] = sub.Name
			}
		}
		cfg, err := r.upstreamProjectConfig(runtime)
		if err == nil {
			add(cfg.Nodes)
		}
	}
	result := make([]monitor.UpstreamCandidate, 0, len(nodes))
	for id, node := range nodes {
		name := names[node.SubscriptionURL]
		if name == "" && node.SubscriptionURL != "" {
			if u, e := url.Parse(node.SubscriptionURL); e == nil {
				name = u.Hostname()
			}
		}
		if name == "" {
			name = "非订阅节点"
		}
		result = append(result, monitor.UpstreamCandidate{ID: id, Name: node.Name, URI: node.URI, SubscriptionID: subscription.ID(node.SubscriptionURL), SubscriptionName: name, SubscriptionURL: node.SubscriptionURL})
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Name == result[j].Name {
			return result[i].ID < result[j].ID
		}
		return result[i].Name < result[j].Name
	})
	return result, nil
}

func (r *Registry) ValidateUpstreamMutation(ctx context.Context, req monitor.UpstreamMutation) error {
	return r.validateUpstreamMutation(ctx, req, nil)
}

func (r *Registry) validateUpstreamMutation(ctx context.Context, req monitor.UpstreamMutation, replacement *config.NodeConfig) error {
	runtimes := r.upstreamRuntimes()
	if len(req.ProjectIDs) == 0 {
		return errors.New("请至少选择一个前置代理适用项目")
	}
	for _, id := range req.ProjectIDs {
		if runtimes[id] == nil {
			return fmt.Errorf("项目 %q 不存在", id)
		}
	}
	if req.Action != "set" && req.Action != "direct" && req.Action != "inherit" {
		return errors.New("不支持的前置代理操作")
	}
	if req.Kind != "node" && req.Kind != "subscription" {
		return errors.New("请选择节点或订阅")
	}
	if req.Kind == "subscription" {
		u, e := url.Parse(req.SubscriptionURL)
		if e != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return errors.New("订阅地址无效")
		}
	} else if len(req.NodeIDs) == 0 {
		return errors.New("请至少选择一个目标节点")
	}
	candidates, err := r.UpstreamCandidates(ctx)
	if err != nil {
		return err
	}
	byID := make(map[string]monitor.UpstreamCandidate, len(candidates))
	for _, candidate := range candidates {
		byID[candidate.ID] = candidate
	}
	for _, id := range req.NodeIDs {
		if _, ok := byID[id]; !ok {
			return fmt.Errorf("目标节点 %q 已不存在，请刷新列表", id)
		}
	}
	if req.Action == "set" {
		if req.Proxy.Disabled {
			return errors.New("设置前置代理时不能同时标记禁用")
		}
		if err := req.Proxy.Validate(); err != nil {
			return err
		}
		if source := req.Proxy.SourceNodeID; source != "" {
			candidate, ok := byID[source]
			if !ok || config.StableNodeKey(candidate.URI) != config.StableNodeKey(req.Proxy.URI) {
				return errors.New("所选前置节点已变更，请重新选择")
			}
		}
		if err := builder.RejectLocalProxyLoop(req.Proxy, r.ports.ReservedPorts("")); err != nil {
			return err
		}
	}
	for _, id := range req.ProjectIDs {
		runtime := runtimes[id]
		cfg, err := r.upstreamProjectConfig(runtime)
		if err != nil {
			return err
		}
		mutation := req
		if replacement != nil {
			mutation.NodeIDs = []string{replacement.StateID()}
			for i, existing := range cfg.Nodes {
				if slices.Contains(req.NodeIDs, existing.StateID()) {
					cfg.Nodes[i] = *replacement
				}
			}
		}
		applyUpstreamSettings(cfg, mutation)
		// Validate selected targets even when they are not yet in this project's cache.
		if replacement != nil {
			cfg.Nodes = append(cfg.Nodes, *replacement)
		} else if req.Kind == "node" {
			for _, nodeID := range req.NodeIDs {
				n := byID[nodeID]
				cfg.Nodes = append(cfg.Nodes, config.NodeConfig{Name: n.Name, URI: n.URI, SubscriptionURL: n.SubscriptionURL, StateKey: n.ID})
			}
		}
		if err := builder.ValidateUpstreams(cfg); err != nil {
			return fmt.Errorf("项目 %q: %w", id, err)
		}
	}
	return nil
}

func applyUpstreamSettings(cfg *config.Config, req monitor.UpstreamMutation) {
	cfg.Upstreams = cfg.Upstreams.Clone()
	list := cfg.Upstreams.Nodes
	keys := req.NodeIDs
	if req.Kind == "subscription" {
		list = cfg.Upstreams.Subscriptions
		keys = []string{req.SubscriptionURL}
	}
	for _, key := range keys {
		switch req.Action {
		case "set":
			list[key] = req.Proxy
		case "direct":
			list[key] = config.UpstreamProxy{Disabled: true}
		case "inherit":
			delete(list, key)
		}
	}
}

// ApplyUpstreamMutation validates every target before writing any file. Failed
// activation rolls all affected projects back, so persisted and live routes agree.
func (r *Registry) ApplyUpstreamMutation(ctx context.Context, req monitor.UpstreamMutation) error {
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	if err := r.ValidateUpstreamMutation(ctx, req); err != nil {
		return fmt.Errorf("%w: %w", monitor.ErrInvalidUpstream, err)
	}
	runtimes := r.upstreamRuntimes()
	ids := normalizeNodeIDs(req.ProjectIDs)
	sort.Strings(ids)
	type update struct {
		runtime       *Runtime
		before, after *config.Config
	}
	updates := make([]update, 0, len(ids))
	for _, id := range ids {
		before, err := config.LoadSettingsReadOnly(runtimes[id].configPath)
		if err != nil {
			return err
		}
		after := *before
		applyUpstreamSettings(&after, req)
		updates = append(updates, update{runtimes[id], before, &after})
	}
	saved := 0
	rollback := func(cause error) error {
		failures := []error{cause}
		for i := saved - 1; i >= 0; i-- {
			u := updates[i]
			if err := u.before.SaveUpstreams(); err != nil {
				failures = append(failures, fmt.Errorf("回滚前置配置: %w", err))
			}
			if err := u.runtime.applyUpstreams(); err != nil {
				failures = append(failures, fmt.Errorf("回滚运行链路: %w", err))
			}
		}
		return errors.Join(failures...)
	}
	for _, u := range updates {
		if err := ctx.Err(); err != nil {
			return rollback(err)
		}
		if err := u.after.SaveUpstreams(); err != nil {
			return rollback(err)
		}
		saved++
	}
	for _, u := range updates {
		if err := ctx.Err(); err != nil {
			return rollback(err)
		}
		if err := u.runtime.applyUpstreams(); err != nil {
			return rollback(err)
		}
	}
	if r.catalog != nil {
		if err := r.catalog.reloadUpstreamRoutes(ctx); err != nil {
			rollbackErr := rollback(err)
			return errors.Join(rollbackErr, r.catalog.reloadUpstreamRoutes(context.WithoutCancel(ctx)))
		}
	}
	return nil
}

func (r *Runtime) applyUpstreams() error {
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	r.mu.RLock()
	boxMgr := r.boxMgr
	r.mu.RUnlock()
	if boxMgr == nil {
		return nil
	}
	return boxMgr.TriggerReload(context.Background())
}

// RewriteUpstreamSubscription handles URL edits and deletion with the same scope.
func rewriteUpstreamSubscription(settings *config.UpstreamSettings, oldURL, newURL string) {
	if oldURL == newURL {
		return
	}
	if proxy, ok := settings.Subscriptions[oldURL]; ok {
		delete(settings.Subscriptions, oldURL)
		if strings.TrimSpace(newURL) != "" {
			settings.Subscriptions[newURL] = proxy
		}
	}
}

// ConfigureNewNodeRouting commits routes and membership before the first reload.
func (r *Registry) ConfigureNewNodeRouting(ctx context.Context, edit monitor.UpstreamMutation, include, exclude []string) error {
	return r.RewriteNodeUpstreams(ctx, nil, nil, &edit, func() error {
		return r.applySharedNodeMembershipMany(edit.NodeIDs, include, exclude)
	})
}

// Stage the replacement identity before changing the shared source. A refresh
// during the edit can therefore use either identity with the same policy.
func (r *Registry) RewriteNodeUpstreams(ctx context.Context, oldIDs []string, replacement *config.NodeConfig, edit *monitor.UpstreamMutation, change func() error) error {
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	if edit != nil {
		if err := r.validateUpstreamMutation(ctx, *edit, replacement); err != nil {
			return fmt.Errorf("%w: %w", monitor.ErrInvalidUpstream, err)
		}
	}
	type migration struct{ before, after *config.Config }
	var updates []migration
	for projectID, runtime := range r.upstreamRuntimes() {
		applyEdit := edit != nil && slices.Contains(edit.ProjectIDs, projectID)
		if len(oldIDs) == 0 && !applyEdit {
			continue
		}
		policy, err := config.LoadUpstreams(runtime.configPath)
		if err != nil {
			return err
		}
		before := &config.Config{Upstreams: policy}
		before.SetFilePath(runtime.configPath)
		after := *before
		after.Upstreams = policy.Clone()
		changed := false
		for _, id := range oldIDs {
			u, exists := policy.Nodes[id]
			if !exists || (replacement != nil && id == replacement.StateID()) {
				continue
			}
			if replacement != nil {
				key := replacement.StateID()
				if existing, ok := policy.Nodes[key]; ok && existing != u {
					return errors.New("新节点地址已有不同的前置配置")
				}
				after.Upstreams.Nodes[key] = u
			}
			changed = true
		}
		if applyEdit {
			mutation := *edit
			if replacement != nil {
				mutation.NodeIDs = []string{replacement.StateID()}
			}
			applyUpstreamSettings(&after, mutation)
			changed = true
		}
		if changed {
			if replacement != nil {
				after.Nodes = []config.NodeConfig{*replacement}
				if err := builder.ValidateUpstreams(&after); err != nil {
					return fmt.Errorf("%w: %w", monitor.ErrInvalidUpstream, err)
				}
			}
			updates = append(updates, migration{before, &after})
		}
	}
	var saved []migration
	rollback := func(cause error) error {
		for _, u := range saved {
			cause = errors.Join(cause, u.before.SaveUpstreams())
		}
		return cause
	}
	if replacement != nil || edit != nil {
		for _, u := range updates {
			if err := u.after.SaveUpstreams(); err != nil {
				return rollback(err)
			}
			saved = append(saved, u)
		}
	}
	if err := change(); err != nil {
		return rollback(err)
	}
	var errs []error
	for _, u := range updates {
		cleanup := false
		for _, id := range oldIDs {
			if replacement != nil && id == replacement.StateID() {
				continue
			}
			if _, exists := u.after.Upstreams.Nodes[id]; exists {
				delete(u.after.Upstreams.Nodes, id)
				cleanup = true
			}
		}
		if !cleanup {
			continue
		}
		if err := u.after.SaveUpstreams(); err != nil {
			errs = append(errs, fmt.Errorf("节点已更新，清理旧前置配置失败: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Build an immutable lookup for the current catalog generation. Ordinary direct
// nodes keep sharing their project probe results through the coordinator.
func (r *Registry) catalogProbeResolver() monitor.CatalogProbeResolver {
	policies, err := r.UpstreamConfigurations()
	unavailable := func(err error) monitor.CatalogProbeResolver {
		return func(monitor.NodeInfo) monitor.CatalogProbe {
			return func(context.Context, bool) (monitor.ProbeResult, error) { return monitor.ProbeResult{}, err }
		}
	}
	if err != nil {
		return unavailable(err)
	}
	hasUpstream := false
	for _, policy := range policies {
		if len(policy.Nodes)+len(policy.Subscriptions) != 0 {
			hasUpstream = true
			break
		}
	}
	if !hasUpstream {
		return nil
	}

	type projectNodes struct {
		id      string
		runtime *Runtime
		cfg     *config.Config
		nodes   map[string]config.NodeConfig
	}
	var projects []projectNodes
	for id, runtime := range r.upstreamRuntimes() {
		cfg, err := r.upstreamProjectConfig(runtime)
		if err != nil {
			return unavailable(fmt.Errorf("读取项目 %s 的节点链路: %w", id, err))
		}
		cfg.Upstreams = policies[id]
		r.applyProbeTargetOverride(cfg)
		nodes := make(map[string]config.NodeConfig, len(cfg.Nodes))
		for _, node := range cfg.Nodes {
			nodes[node.StateID()] = node
		}
		projects = append(projects, projectNodes{id, runtime, cfg, nodes})
	}
	sort.Slice(projects, func(i, j int) bool { return projects[i].id < projects[j].id })
	return func(info monitor.NodeInfo) monitor.CatalogProbe {
		var routes []catalogProbeRoute
		configured := false
		for _, project := range projects {
			node, ok := project.nodes[info.ID]
			if !ok {
				// An included subscription can already have new nodes in the
				// catalog before this project refreshes its own node cache.
				if info.SubscriptionURL == "" || !slices.Contains(project.cfg.Subscriptions, info.SubscriptionURL) || !project.cfg.EffectiveSubscriptionEnabled(info.SubscriptionURL) {
					continue
				}
				node = config.NodeConfig{Name: info.Name, URI: info.URI, StateKey: info.ID, Source: config.NodeSourceSubscription, SubscriptionURL: info.SubscriptionURL}
				if project.cfg.NodeExcluded(node) {
					continue
				}
			}
			upstream, err := project.cfg.RoutingUpstream(node)
			if err != nil {
				return unavailable(fmt.Errorf("项目 %s: %w", project.id, err))(info)
			}
			configured = configured || upstream.Fingerprint() != ""
			routes = append(routes, catalogProbeRoute{project.id, project.runtime, node, upstream, project.cfg})
		}
		if !configured {
			return nil
		}
		return func(ctx context.Context, trace bool) (monitor.ProbeResult, error) {
			var aggregate monitor.ProbeResult
			var failures []error
			for _, route := range routes {
				if err := ctx.Err(); err != nil {
					failures = append(failures, err)
					break
				}
				result, err := route.probe(ctx, info.Tag, trace)
				if err != nil {
					failures = append(failures, fmt.Errorf("项目 %s: %w", route.id, err))
				}
				if result.Latency > aggregate.Latency {
					aggregate.Latency = result.Latency
				}
				aggregate.TraceAttempts += result.TraceAttempts
				if result.TraceOK {
					aggregate.IP, aggregate.Region, aggregate.Country = result.IP, result.Region, result.Country
				}
			}
			err := errors.Join(failures...)
			if trace {
				aggregate.TraceOK = err == nil
				if err != nil {
					aggregate.TraceError = err.Error()
				}
			} else {
				aggregate.ConnectivityOK = err == nil
				if err != nil {
					aggregate.ConnectivityError = err.Error()
				}
			}
			return aggregate, err
		}
	}
}

type catalogProbeRoute struct {
	id       string
	runtime  *Runtime
	node     config.NodeConfig
	upstream config.UpstreamProxy
	cfg      *config.Config
}

func (route catalogProbeRoute) probe(ctx context.Context, preferredTag string, trace bool) (monitor.ProbeResult, error) {
	if manager := route.runtime.MonitorManager(); manager != nil {
		if tag := manager.TagForRoute(route.node.StateID(), preferredTag, route.upstream.Fingerprint()); tag != "" {
			if trace {
				return manager.TraceNode(ctx, tag)
			}
			return manager.ProbeConnectivity(ctx, tag)
		}
	}
	return probeIsolatedRoute(ctx, route.node, route.upstream, route.cfg, trace)
}

// SnapshotSubscriptionRouting provides rollback for a subscription definition,
// its project membership, and mandatory upstream policy.
func (r *Registry) SnapshotSubscriptionRouting() (func() error, error) {
	type snapshot struct {
		runtime *Runtime
		cfg     *config.Config
	}
	var snapshots []snapshot
	for _, runtime := range r.upstreamRuntimes() {
		cfg, err := config.LoadSettingsReadOnly(runtime.configPath)
		if err != nil {
			return nil, err
		}
		snapshots = append(snapshots, snapshot{runtime, cfg})
	}
	return func() error {
		r.catalogMu.Lock()
		defer r.catalogMu.Unlock()
		var failures []error
		for _, item := range snapshots {
			if err := item.cfg.SaveSubscriptionRouting(); err != nil {
				failures = append(failures, err)
				continue
			}
			item.runtime.setSubscriptionReferences(item.cfg.SelectedSubscriptions, item.cfg.ExcludedSubscriptions)
			if err := item.runtime.applyUpstreams(); err != nil {
				failures = append(failures, err)
			}
		}
		return errors.Join(failures...)
	}, nil
}
