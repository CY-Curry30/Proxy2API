package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"Proxy2API/internal/config"
)

type UpstreamCandidate struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	URI              string `json:"uri"`
	SubscriptionID   string `json:"subscription_id,omitempty"`
	SubscriptionName string `json:"subscription_name"`
	SubscriptionURL  string `json:"-"`
}

type UpstreamMutation struct {
	Kind            string               `json:"kind"`
	NodeIDs         []string             `json:"node_ids,omitempty"`
	SubscriptionURL string               `json:"subscription_url,omitempty"`
	ProjectIDs      []string             `json:"project_ids"`
	Action          string               `json:"action"` // set, direct, inherit
	Proxy           config.UpstreamProxy `json:"proxy"`
}

var ErrInvalidUpstream = errors.New("前置代理配置无效")

type UpstreamTestResult struct {
	OK          bool      `json:"ok"`
	Fingerprint string    `json:"fingerprint"`
	Target      string    `json:"target"`
	LatencyMS   int64     `json:"latency_ms"`
	StatusCode  int       `json:"status_code"`
	TestedAt    time.Time `json:"tested_at"`
	Error       string    `json:"error,omitempty"`
}

type UpstreamController interface {
	UpstreamCandidates(context.Context) ([]UpstreamCandidate, error)
	UpstreamConfigurations() (map[string]config.UpstreamSettings, error)
	ValidateUpstreamMutation(context.Context, UpstreamMutation) error
	ApplyUpstreamMutation(context.Context, UpstreamMutation) error
	ConfigureNewNodeRouting(ctx context.Context, edit UpstreamMutation, include, exclude []string) error
	TestUpstream(context.Context, config.UpstreamProxy) UpstreamTestResult
	SnapshotSubscriptionRouting() (func() error, error)
	RewriteNodeUpstreams(ctx context.Context, oldIDs []string, replacement *config.NodeConfig, edit *UpstreamMutation, change func() error) error
}

// Both creation paths supply the actual additions, after import deduplication.
func (s *Server) configureAddedNodes(ctx context.Context, nodes []config.NodeConfig, include, exclude []string, edit *UpstreamMutation) (err error) {
	if len(nodes) == 0 {
		return nil
	}
	defer func() {
		if err == nil {
			return
		}
		names := make([]string, 0, len(nodes))
		for _, node := range nodes {
			names = append(names, node.Name)
		}
		if _, rollbackErr := s.nodeMgr.DeleteNodes(context.WithoutCancel(ctx), names); rollbackErr != nil {
			err = errors.Join(err, fmt.Errorf("回滚新增节点失败: %w", rollbackErr))
		}
	}()
	ids := make([]string, 0, len(nodes))
	for _, node := range nodes {
		ids = append(ids, node.StateID())
	}
	if edit == nil {
		if len(include)+len(exclude) > 0 {
			return s.projects.ApplySharedNodeMembershipMany(ids, include, exclude)
		}
		return s.setCurrentProjectNodesIncluded(nodes, true)
	}
	controller, err := s.upstreamController()
	if err != nil {
		return err
	}
	if edit.Action != "set" {
		return fmt.Errorf("%w: 新增节点仅支持设置前置代理", ErrInvalidUpstream)
	}
	if len(include)+len(exclude) == 0 && s.hasProjectScope() {
		include = []string{s.projectID}
	}
	if len(edit.ProjectIDs) == 0 {
		edit.ProjectIDs = include
	}
	// A route can only apply to projects that will receive the new nodes.
	edit.ProjectIDs, err = ResolveUpstreamProjects(edit.ProjectIDs, "", include)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidUpstream, err)
	}
	edit.Kind, edit.NodeIDs, edit.SubscriptionURL = "node", ids, ""
	edit.Proxy.URI = strings.TrimSpace(edit.Proxy.URI)
	edit.Proxy.Name = strings.TrimSpace(edit.Proxy.Name)
	return controller.ConfigureNewNodeRouting(ctx, *edit, include, exclude)
}

func (s *Server) changeNodeWithUpstreams(ctx context.Context, oldIDs []string, replacement *config.NodeConfig, edit *UpstreamMutation, change func() error) error {
	if edit != nil {
		if _, err := s.upstreamController(); err != nil {
			return err
		}
		if err := s.prepareUpstreamMutation(edit); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidUpstream, err)
		}
	}
	if controller, ok := s.projects.(UpstreamController); ok && (len(oldIDs) > 0 || edit != nil) {
		s.routingMu.Lock()
		defer s.routingMu.Unlock()
		return controller.RewriteNodeUpstreams(ctx, oldIDs, replacement, edit, change)
	}
	return change()
}

// ResolveUpstreamProjects is deliberately stricter than ordinary source
// membership: global upstream edits always require an explicit nonempty scope.
func ResolveUpstreamProjects(requested []string, current string, known []string) ([]string, error) {
	valid := make(map[string]bool, len(known))
	for _, id := range known {
		valid[id] = true
	}
	selected := make(map[string]bool)
	for _, id := range requested {
		id = strings.TrimSpace(id)
		if !valid[id] {
			return nil, fmt.Errorf("项目 %q 不存在", id)
		}
		selected[id] = true
	}
	if current != "" {
		if !valid[current] {
			return nil, errors.New("当前项目已不存在")
		}
		selected[current] = true
	}
	if len(selected) == 0 {
		return nil, errors.New("请至少选择一个前置代理适用项目")
	}
	result := make([]string, 0, len(selected))
	for id := range selected {
		result = append(result, id)
	}
	sort.Strings(result)
	return result, nil
}

func (s *Server) upstreamController() (UpstreamController, error) {
	controller, ok := s.projects.(UpstreamController)
	if !ok {
		return nil, errors.New("前置代理需要项目管理器")
	}
	return controller, nil
}

func (s *Server) upstreamProjects(requested []string) ([]string, error) {
	var known []string
	for _, project := range s.projects.ListProjects() {
		known = append(known, project.ID)
	}
	current := ""
	if s.hasProjectScope() {
		current = s.projectID
	}
	return ResolveUpstreamProjects(requested, current, known)
}

func (s *Server) prepareUpstreamMutation(req *UpstreamMutation) error {
	var err error
	req.ProjectIDs, err = s.upstreamProjects(req.ProjectIDs)
	if err != nil {
		return err
	}
	req.Proxy.URI = strings.TrimSpace(req.Proxy.URI)
	req.Proxy.Name = strings.TrimSpace(req.Proxy.Name)
	return nil
}

func (s *Server) handleUpstreams(w http.ResponseWriter, r *http.Request) {
	controller, err := s.upstreamController()
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	switch r.Method {
	case http.MethodGet:
		configs, err := controller.UpstreamConfigurations()
		if err != nil {
			w.WriteHeader(500)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, map[string]any{"projects": configs})
	case http.MethodPut:
		if s.enqueueAsyncMutation(w, r, TaskSpec{Kind: "upstream.update", Scope: "workspace", Exclusive: true, Message: "正在保存前置代理并更新项目"}, (*Server).handleUpstreams) {
			return
		}
		s.routingMu.Lock()
		defer s.routingMu.Unlock()
		var req UpstreamMutation
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			w.WriteHeader(400)
			writeJSON(w, map[string]any{"error": "请求格式错误"})
			return
		}
		if err := s.prepareUpstreamMutation(&req); err != nil {
			w.WriteHeader(400)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		if err := controller.ApplyUpstreamMutation(r.Context(), req); err != nil {
			if errors.Is(err, ErrInvalidUpstream) {
				w.WriteHeader(http.StatusBadRequest)
			} else {
				w.WriteHeader(http.StatusInternalServerError)
			}
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, map[string]any{"message": "前置代理配置已生效", "project_ids": req.ProjectIDs})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleUpstreamCandidates(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(405)
		return
	}
	controller, err := s.upstreamController()
	if err != nil {
		http.Error(w, err.Error(), 503)
		return
	}
	candidates, err := controller.UpstreamCandidates(r.Context())
	if err != nil {
		w.WriteHeader(500)
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}
	nodeQuery := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("name")))
	subscriptionQuery := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("subscription")))
	filtered := make([]UpstreamCandidate, 0)
	for _, item := range candidates {
		if strings.Contains(strings.ToLower(item.Name), nodeQuery) && strings.Contains(strings.ToLower(item.SubscriptionName), subscriptionQuery) {
			filtered = append(filtered, item)
		}
	}
	writeJSON(w, map[string]any{"nodes": filtered})
}

func (s *Server) handleUpstreamTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(405)
		return
	}
	controller, err := s.upstreamController()
	if err != nil {
		http.Error(w, err.Error(), 503)
		return
	}
	var req UpstreamMutation
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32768)).Decode(&req); err != nil {
		w.WriteHeader(400)
		writeJSON(w, map[string]any{"error": "请求格式错误"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	if err := s.prepareUpstreamMutation(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}
	if req.Kind != "" {
		req.Action = "set"
		if err := controller.ValidateUpstreamMutation(ctx, req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
	}
	writeJSON(w, controller.TestUpstream(ctx, req.Proxy))
}

// upstreamSummaries captures persisted policy once per response and exposes
// names only; URI credentials are confined to the authenticated editor.
func (s *Server) upstreamSummaries() func(config.NodeConfig, bool) string {
	controller, err := s.upstreamController()
	if err != nil {
		return func(config.NodeConfig, bool) string { return "" }
	}
	settings, err := controller.UpstreamConfigurations()
	if err != nil {
		return func(config.NodeConfig, bool) string { return "前置配置读取失败" }
	}
	return func(node config.NodeConfig, subscription bool) string {
		var labels []string
		for id, policy := range settings {
			if s.hasProjectScope() && id != s.projectID {
				continue
			}
			cfg := config.Config{Upstreams: policy}
			u, source := cfg.EffectiveUpstream(node)
			if subscription {
				u, _ = policy.Subscriptions[node.SubscriptionURL]
				source = "subscription"
			}
			if u.URI == "" && !u.Disabled {
				continue
			}
			label := u.Name
			if label == "" {
				label = "手动前置代理"
			}
			if u.Disabled {
				label = "直连"
			} else if !subscription && source == "subscription" {
				label += "（继承订阅）"
			}
			if !s.hasProjectScope() {
				label = id + ": " + label
			}
			labels = append(labels, label)
		}
		sort.Strings(labels)
		return strings.Join(labels, "；")
	}
}
