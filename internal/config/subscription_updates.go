package config

import (
	"errors"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

const DefaultSubscriptionUpdateInterval = 24 * time.Hour

// SubscriptionUpdateConfig belongs to a shared URL and is inherited by its projects.
type SubscriptionUpdateConfig struct {
	Enabled  bool          `yaml:"enabled" json:"enabled"`
	Interval time.Duration `yaml:"interval" json:"interval"`
	// Priority is added to the scheduling score of nodes from this subscription.
	Priority int `yaml:"priority,omitempty" json:"priority"`
}

func (c *Config) SubscriptionUpdate(rawURL string) SubscriptionUpdateConfig {
	setting := c.SubscriptionUpdates[rawURL]
	if setting.Interval <= 0 {
		setting.Interval = DefaultSubscriptionUpdateInterval
	}
	if setting.Priority < 0 {
		setting.Priority = 0
	}
	return setting
}

// SubscriptionPriority returns the project override when present, otherwise
// the shared subscription priority.
func (c *Config) SubscriptionPriority(rawURL string) int {
	if c == nil {
		return 0
	}
	if priority, ok := c.SubscriptionPriorityOverrides[rawURL]; ok {
		if priority < 0 {
			return 0
		}
		return priority
	}
	return 0
}

func CloneSubscriptionPriorityOverrides(source map[string]int) map[string]int {
	cloned := make(map[string]int, len(source))
	for rawURL, priority := range source {
		cloned[rawURL] = priority
	}
	return cloned
}

// EffectiveNodePriority applies node overrides before subscription priorities.
func (c *Config) EffectiveNodePriority(node NodeConfig) int {
	if c != nil {
		if !c.sourcesOnly {
			if priority, ok := c.NodePriorityOverrides[node.StateID()]; ok {
				return nonNegativePriority(priority)
			}
		}
		if node.SubscriptionURL != "" {
			return c.SubscriptionPriority(node.SubscriptionURL)
		}
	}
	return nonNegativePriority(node.Priority)
}

// InheritedNodePriority skips the current-scope node override.
func (c *Config) InheritedNodePriority(node NodeConfig) int {
	if c != nil {
		if node.SubscriptionURL != "" {
			return c.SubscriptionPriority(node.SubscriptionURL)
		}
	}
	return nonNegativePriority(node.Priority)
}

func (c *Config) NodePriorityOverride(node NodeConfig) (int, bool) {
	if c == nil {
		return 0, false
	}
	priority, ok := c.NodePriorityOverrides[node.StateID()]
	return nonNegativePriority(priority), ok
}

func nonNegativePriority(priority int) int {
	if priority < 0 {
		return 0
	}
	return priority
}

func CloneNodePriorityOverrides(source map[string]int) map[string]int {
	cloned := make(map[string]int, len(source))
	for nodeID, priority := range source {
		cloned[nodeID] = priority
	}
	return cloned
}

func CloneSubscriptionUpdates(source map[string]SubscriptionUpdateConfig) map[string]SubscriptionUpdateConfig {
	cloned := make(map[string]SubscriptionUpdateConfig, len(source))
	for rawURL, setting := range source {
		cloned[rawURL] = setting
	}
	return cloned
}

func (c *Config) PruneSubscriptionUpdates() {
	configured := make(map[string]bool, len(c.Subscriptions))
	for _, rawURL := range c.Subscriptions {
		configured[rawURL] = true
	}
	for rawURL := range c.SubscriptionUpdates {
		if !configured[rawURL] {
			delete(c.SubscriptionUpdates, rawURL)
		}
	}
}

// SaveSubscriptionAutoDisabled persists only lifecycle state. A background
// refresh must not overwrite catalog edits or runtime settings saved meanwhile.
func (c *Config) SaveSubscriptionAutoDisabled() error {
	settingsWriteMu.Lock()
	defer settingsWriteMu.Unlock()
	if c == nil || c.filePath == "" {
		return errors.New("配置文件路径未知")
	}
	if c.sourcesOnly {
		doc, err := c.loadSharedDocument()
		if err != nil {
			return err
		}
		doc.AutoDisabledSubscriptions = append([]string(nil), c.AutoDisabledSubscriptions...)
		return c.saveSharedDocument(doc)
	}
	data, err := os.ReadFile(c.filePath)
	if err != nil {
		return err
	}
	var saved Config
	if err := yaml.Unmarshal(data, &saved); err != nil {
		return err
	}
	saved.AutoDisabledSubscriptions = append([]string(nil), c.AutoDisabledSubscriptions...)
	data, err = yaml.Marshal(&saved)
	if err != nil {
		return err
	}
	return writeFileWithLock(c.filePath, data, 0o644)
}
