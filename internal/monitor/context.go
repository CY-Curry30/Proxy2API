package monitor

import "context"

type contextKey string

const (
	managerKey      contextKey = "Proxy2API.monitor"
	taskReporterKey contextKey = "Proxy2API.monitor.taskReporter"
)

func taskReporterFromContext(ctx context.Context) *TaskReporter {
	if ctx == nil {
		return nil
	}
	reporter, _ := ctx.Value(taskReporterKey).(*TaskReporter)
	return reporter
}

// ContextWith attaches the manager into context so downstream components can reuse it.
func ContextWith(ctx context.Context, mgr *Manager) context.Context {
	if mgr == nil {
		return ctx
	}
	return context.WithValue(ctx, managerKey, mgr)
}

// FromContext extracts a manager if present.
func FromContext(ctx context.Context) *Manager {
	mgr, _ := ctx.Value(managerKey).(*Manager)
	return mgr
}
