package subscription

import (
	"time"

	"Proxy2API/internal/config"
)

// UpdateSchedules installs the shared URL settings without fetching any nodes.
func (m *Manager) UpdateSchedules(settings map[string]config.SubscriptionUpdateConfig) {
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

// Keep individual deadlines stable when unrelated subscriptions change. A fresh
// response (including a failed attempt) rebases only that URL's next attempt.
func (m *Manager) reconcileSchedulesLocked(now time.Time) {
	m.status.NextRefresh = time.Time{}
	for _, rawURL := range m.baseCfg.Subscriptions {
		info := m.items[rawURL]
		setting := m.baseCfg.SubscriptionUpdate(rawURL)
		changed := info.AutoUpdate != setting.Enabled || info.RefreshInterval != setting.Interval.String()
		info.AutoUpdate = setting.Enabled
		info.RefreshInterval = setting.Interval.String()
		if !setting.Enabled || m.baseCfg.SubscriptionManuallyDisabled(rawURL) || m.baseCfg.SubscriptionGloballyManuallyDisabled(rawURL) {
			info.NextRefresh = time.Time{}
		} else if !info.LastRefresh.IsZero() {
			info.NextRefresh = info.LastRefresh.Add(setting.Interval)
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

// One timer follows the earliest URL deadline; manual refreshes and shared
// responses wake it so the displayed deadline and the actual timer agree.
func (m *Manager) refreshLoop(_ time.Duration) {
	m.mu.RLock()
	loopCtx, manualRefresh := m.ctx, m.manualRefresh
	m.mu.RUnlock()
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
		case <-loopCtx.Done():
			return
		case <-m.scheduleChanged:
			continue
		case <-manualRefresh:
			m.doRefresh(true)
		case <-tick:
			m.mu.Lock()
			urls := m.dueSubscriptionsLocked(time.Now())
			m.mu.Unlock()
			if len(urls) > 0 {
				m.doRefreshSelected(urls)
			}
		}
	}
}
