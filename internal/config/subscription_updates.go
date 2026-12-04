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
}

func (c *Config) SubscriptionUpdate(rawURL string) SubscriptionUpdateConfig {
	setting := c.SubscriptionUpdates[rawURL]
	if setting.Interval <= 0 {
		setting.Interval = DefaultSubscriptionUpdateInterval
	}
	return setting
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
