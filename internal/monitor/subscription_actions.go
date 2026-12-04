package monitor

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

func subscriptionURLExists(urls []string, target string) bool {
	for _, rawURL := range urls {
		if rawURL == target {
			return true
		}
	}
	return false
}

func (s *Server) subscriptionEnabledInScope(rawURL string, global bool) bool {
	enabled := !s.subscriptionGloballyDisabled(rawURL)
	if !global {
		s.cfgMu.RLock()
		if s.cfgSrc != nil {
			enabled = enabled && s.cfgSrc.SubscriptionEnabled(rawURL)
		}
		s.cfgMu.RUnlock()
	}
	return enabled
}

// PATCH membership is additive: only missing bindings are saved and reloaded.
// Unselected projects and subscriptions' schedules and enable gates stay intact.
func (s *Server) applySubscriptionToProjects(w http.ResponseWriter, r *http.Request, req subscriptionMutationRequest, urls []string) {
	if req.URL == "" || req.Enabled != nil || len(*req.Projects) == 0 {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": "请指定订阅和要应用的项目"})
		return
	}
	if !subscriptionURLExists(urls, req.URL) {
		w.WriteHeader(http.StatusNotFound)
		writeJSON(w, map[string]any{"error": "订阅不存在"})
		return
	}
	if s.projects == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"error": "项目管理未启用"})
		return
	}
	projects := make(map[string]ProjectSummary)
	for _, project := range s.projects.ListProjects() {
		projects[project.ID] = project
	}
	seen := make(map[string]bool)
	include := make([]string, 0, len(*req.Projects))
	skipped := 0
	for _, id := range *req.Projects {
		id = strings.TrimSpace(id)
		project, ok := projects[id]
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": fmt.Sprintf("项目 %q 不存在", id)})
			return
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		if projectUsesSubscription(project.Settings, req.URL) {
			skipped++
			continue
		}
		include = append(include, id)
	}
	if len(include) > 0 {
		if err := s.projects.ApplySharedSubscriptionMembership(req.URL, include, nil); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
	}
	payload := map[string]any{"skipped": len(include) == 0, "applied_count": len(include), "skipped_count": skipped}
	var reloadErrors []error
	for _, id := range include {
		if err := s.projects.ReloadProjectSources(r.Context(), id); err != nil {
			reloadErrors = append(reloadErrors, fmt.Errorf("%s: %w", id, err))
		}
	}
	if err := errors.Join(reloadErrors...); err != nil {
		payload["reload_error"] = err.Error()
	}
	writeJSON(w, payload)
}
