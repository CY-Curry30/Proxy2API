package project

import (
	"fmt"
	"os"
	"time"

	"Proxy2API/internal/config"

	"gopkg.in/yaml.v3"
)

// Migrate each URL once. If its consumers had different enabled schedules,
// retain the shortest interval so the upgrade never reduces refresh frequency.
func migrateSubscriptionUpdates(workspace *config.Workspace, shared *config.Config) error {
	missing := make(map[string]bool)
	for _, rawURL := range shared.Subscriptions {
		if _, ok := shared.SubscriptionUpdates[rawURL]; !ok {
			missing[rawURL] = true
		}
	}
	if len(missing) == 0 {
		return nil
	}
	updates := config.CloneSubscriptionUpdates(shared.SubscriptionUpdates)
	for rawURL := range missing {
		updates[rawURL] = config.SubscriptionUpdateConfig{Interval: config.DefaultSubscriptionUpdateInterval}
	}
	for _, id := range workspace.SortedProjectIDs() {
		path, err := workspace.ProjectConfigPath(id)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("读取项目旧订阅计划: %w", err)
		}
		var cfg config.Config
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			return err
		}
		if !cfg.SubscriptionRefresh.Enabled {
			continue
		}
		cfg.Subscriptions = shared.Subscriptions
		interval := cfg.SubscriptionRefresh.Interval
		if interval < 5*time.Minute {
			interval = config.DefaultSubscriptionUpdateInterval
		}
		for _, rawURL := range cfg.EffectiveSubscriptions() {
			if !missing[rawURL] {
				continue
			}
			current := updates[rawURL]
			if !current.Enabled || interval < current.Interval {
				updates[rawURL] = config.SubscriptionUpdateConfig{Enabled: true, Interval: interval}
			}
		}
	}
	shared.SubscriptionUpdates = updates
	return shared.SaveSettings()
}
