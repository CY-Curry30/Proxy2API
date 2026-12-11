package subscription

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"Proxy2API/internal/config"
	"Proxy2API/internal/monitor"
)

// FetchCoordinator holds completed catalog updates and delivers them to projects.
// A project that starts later can catch up from the same results.
type FetchCoordinator struct {
	mu               sync.Mutex
	entries          map[string]sharedFetchResult
	subscribers      map[string]func([]string) error
	catalog          *Manager
	projectSuccesses map[string]time.Time // Successes awaiting a catalog schedule update.
}

type sharedFetchResult struct {
	info         monitor.SubscriptionInfo
	nodes        []config.NodeConfig
	autoDisabled bool
}

func NewFetchCoordinator() *FetchCoordinator {
	return &FetchCoordinator{
		entries:     make(map[string]sharedFetchResult),
		subscribers: make(map[string]func([]string) error),
	}
}

func (c *FetchCoordinator) registerCatalog(m *Manager) func() {
	c.mu.Lock()
	c.catalog = m
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		if c.catalog == m {
			c.catalog = nil
		}
		c.mu.Unlock()
	}
}

// Projects publish only completion times. Their fetched data stays local.
func (c *FetchCoordinator) recordProjectSuccesses(completed map[string]time.Time) *Manager {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.projectSuccesses == nil {
		c.projectSuccesses = make(map[string]time.Time, len(completed))
	}
	for rawURL, at := range completed {
		if at.After(c.projectSuccesses[rawURL]) {
			c.projectSuccesses[rawURL] = at
		}
	}
	return c.catalog
}

func (c *FetchCoordinator) takeProjectSuccesses() map[string]time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	completed := c.projectSuccesses
	c.projectSuccesses = nil
	return completed
}

func (c *FetchCoordinator) subscribe(owner string, apply func([]string) error) func() {
	c.mu.Lock()
	c.subscribers[owner] = apply
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		delete(c.subscribers, owner)
		c.mu.Unlock()
	}
}

func (c *FetchCoordinator) results(urls []string) []sharedFetchResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	results := make([]sharedFetchResult, 0, len(urls))
	for _, rawURL := range urls {
		if result, ok := c.entries[rawURL]; ok {
			results = append(results, result)
		}
	}
	return results
}

func (c *FetchCoordinator) retain(urls []string) {
	configured := make(map[string]bool, len(urls))
	for _, rawURL := range urls {
		configured[rawURL] = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for rawURL := range c.entries {
		if !configured[rawURL] {
			delete(c.entries, rawURL)
		}
	}
}

func (c *FetchCoordinator) update(results []sharedFetchResult, notify bool) error {
	if len(results) == 0 {
		return nil
	}
	c.mu.Lock()
	urls := make([]string, 0, len(results))
	for _, result := range results {
		c.entries[result.info.URL] = result
		urls = append(urls, result.info.URL)
	}
	if !notify {
		c.mu.Unlock()
		return nil
	}
	subscribers := make(map[string]func([]string) error, len(c.subscribers))
	for owner, apply := range c.subscribers {
		subscribers[owner] = apply
	}
	c.mu.Unlock()

	// Each project applies a batch once. Keep callbacks outside the lock so
	// starting or stopping a project can proceed during a catalog update.
	var wg sync.WaitGroup
	applyErrors := make(chan error, len(subscribers))
	for owner, apply := range subscribers {
		wg.Go(func() {
			if err := apply(urls); err != nil {
				applyErrors <- fmt.Errorf("项目 %s 同步订阅失败: %w", owner, err)
			}
		})
	}
	wg.Wait()
	close(applyErrors)
	var errs []error
	for err := range applyErrors {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (m *Manager) sharedFetchResults(urls []string) []sharedFetchResult {
	m.mu.RLock()
	defer m.mu.RUnlock()
	results := make([]sharedFetchResult, 0, len(urls))
	for _, rawURL := range urls {
		info := m.items[rawURL]
		if info.LastRefresh.IsZero() {
			continue
		}
		nodes := m.nodeCache[rawURL]
		// A manual pause masks the provider's status in the catalog. Projects
		// still need the fetch outcome and the cached nodes for that URL.
		if info.Status == "disabled" {
			switch {
			case info.LastError != "":
				info.Status = "error"
			case len(nodes) > 0:
				info.Status = "active"
			}
		}
		projectNodes := append([]config.NodeConfig(nil), nodes...)
		for i := range projectNodes {
			projectNodes[i].SubscriptionURL = rawURL
			projectNodes[i].Port = 0
			projectNodes[i].Username = ""
			projectNodes[i].Password = ""
		}
		results = append(results, sharedFetchResult{
			info:         info,
			nodes:        projectNodes,
			autoDisabled: m.baseCfg.SubscriptionAutoDisabled(rawURL),
		})
	}
	return results
}

// RestoreSharedFetches makes the persisted catalog available before projects start.
func (m *Manager) RestoreSharedFetches() {
	if m.fetchCoordinator != nil {
		m.fetchCoordinator.retain(m.baseCfg.Subscriptions)
		_ = m.fetchCoordinator.update(m.sharedFetchResults(m.baseCfg.Subscriptions), false)
	}
}
