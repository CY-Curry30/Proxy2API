package subscription

import (
	"time"

	"Proxy2API/internal/config"
	"Proxy2API/internal/state"
)

// UpdateSchedules installs the shared URL settings without fetching any nodes.
func (m *Manager) UpdateSchedules(settings map[string]config.SubscriptionUpdateConfig) {
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if m.ctx.Err() != nil {
		return
	}
	m.mu.Lock()
	m.baseCfg.SubscriptionUpdates = config.CloneSubscriptionUpdates(settings)
	m.reconcileSchedulesLocked(time.Now())
	m.mu.Unlock()
	m.wakeSchedule()
	m.persistState(true)
}

func (m *Manager) wakeSchedule() {
	select {
	case m.scheduleChanged <- struct{}{}:
	default:
	}
}

// Older snapshots recorded the next deadline and the interval used to compute it.
func restoredScheduleBase(item state.SubscriptionInfo) time.Time {
	if !item.ScheduleBase.IsZero() || item.LastRefresh.IsZero() {
		return item.ScheduleBase
	}
	if !item.NextRefresh.IsZero() {
		if interval, err := time.ParseDuration(item.RefreshInterval); err == nil && interval > 0 {
			return item.NextRefresh.Add(-interval)
		}
	}
	return item.LastRefresh
}

func (m *Manager) advanceSchedulesLocked(completed map[string]time.Time) bool {
	changed := false
	for rawURL, at := range completed {
		if _, configured := m.items[rawURL]; configured && at.After(m.scheduleBase[rawURL]) {
			m.scheduleBase[rawURL] = at
			changed = true
		}
	}
	return changed
}

func (m *Manager) applyProjectSchedules() {
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if m.ctx.Err() == nil && m.applyPendingProjectSchedules() {
		m.wakeSchedule()
		m.persistState(true)
	}
}

// The caller holds the catalog refresh lock. Drain pending successes before
// selecting due URLs, including when the timer was waiting on another refresh.
func (m *Manager) applyPendingProjectSchedules() bool {
	if m.fetchCoordinator == nil {
		return false
	}
	completed := m.fetchCoordinator.takeProjectSuccesses()
	if len(completed) == 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.advanceSchedulesLocked(completed) {
		return false
	}
	m.reconcileSchedulesLocked(time.Now())
	return true
}

func (m *Manager) reconcileSchedulesLocked(now time.Time) {
	m.status.NextRefresh = time.Time{}
	for _, rawURL := range m.baseCfg.Subscriptions {
		info := m.items[rawURL]
		setting := m.baseCfg.SubscriptionUpdate(rawURL)
		changed := info.AutoUpdate != setting.Enabled || info.RefreshInterval != setting.Interval.String()
		info.AutoUpdate = setting.Enabled
		info.RefreshInterval = setting.Interval.String()
		if !m.scheduledRefresh || !setting.Enabled || m.baseCfg.SubscriptionManuallyDisabled(rawURL) || m.baseCfg.SubscriptionGloballyManuallyDisabled(rawURL) {
			info.NextRefresh = time.Time{}
		} else if base := m.scheduleBase[rawURL]; !base.IsZero() {
			info.NextRefresh = base.Add(setting.Interval)
		} else if changed || info.NextRefresh.IsZero() {
			info.NextRefresh = now.Add(setting.Interval)
		}
		if !info.NextRefresh.IsZero() && (m.status.NextRefresh.IsZero() || info.NextRefresh.Before(m.status.NextRefresh)) {
			m.status.NextRefresh = info.NextRefresh
		}
		m.items[rawURL] = info
	}
}

func (m *Manager) dueSubscriptionsLocked(now time.Time) []string {
	m.reconcileSchedulesLocked(now)
	urls := make([]string, 0)
	for _, rawURL := range m.baseCfg.Subscriptions {
		next := m.items[rawURL].NextRefresh
		if !next.IsZero() && !next.After(now) {
			urls = append(urls, rawURL)
		}
	}
	return urls
}

// The catalog's timer follows the earliest URL deadline.
func (m *Manager) refreshLoop() {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		m.mu.Lock()
		m.reconcileSchedulesLocked(time.Now())
		next := m.status.NextRefresh
		m.mu.Unlock()
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		var tick <-chan time.Time
		if !next.IsZero() {
			delay := time.Until(next)
			if delay < 0 {
				delay = 0
			}
			timer.Reset(delay)
			tick = timer.C
		}
		select {
		case <-m.ctx.Done():
			return
		case <-m.scheduleChanged:
			continue
		case <-tick:
			m.refreshMu.Lock()
			if m.applyPendingProjectSchedules() {
				m.persistState(true)
			}
			m.mu.Lock()
			urls := m.dueSubscriptionsLocked(time.Now())
			m.mu.Unlock()
			if len(urls) > 0 {
				m.logger.Infof("全局自动更新 %d 条订阅", len(urls))
				_, _ = m.refreshSubscriptions(urls, true)
			}
			m.refreshMu.Unlock()
		}
	}
}
