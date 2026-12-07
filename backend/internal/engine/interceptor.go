package engine

import (
	"context"
	"sort"
	"strings"
	"sync"

	"github.com/treesync/treesync/internal/model"
)

// EventInterceptor is a pluggable middleware hook invoked during local CDC capture (BeforeEmit)
// and remote replication apply (BeforeApply). Typical uses include PII field masking/redaction,
// cross-tenant column mapping, business validation, audit logging, and webhook dispatch.
type EventInterceptor interface {
	Name() string
	// BeforeEmit runs before a locally captured event is persisted to _sync_outbox.
	// Return proceed=false with err=nil to suppress emitting the event.
	BeforeEmit(ctx context.Context, nodeID string, evt *model.SyncEvent) (proceed bool, err error)
	// BeforeApply runs before a remote event is applied to the local database.
	// Return proceed=false with err=nil to skip applying the event (still marked INTERCEPTED for idempotency).
	BeforeApply(ctx context.Context, nodeID string, evt *model.SyncEvent) (proceed bool, err error)
}

// BaseInterceptor provides default pass-through implementations so custom interceptors
// only need to override the hook(s) they care about.
type BaseInterceptor struct{}

func (BaseInterceptor) BeforeEmit(_ context.Context, _ string, _ *model.SyncEvent) (bool, error) {
	return true, nil
}

func (BaseInterceptor) BeforeApply(_ context.Context, _ string, _ *model.SyncEvent) (bool, error) {
	return true, nil
}

var (
	globalInterceptorMu   sync.RWMutex
	globalInterceptors    = map[string]EventInterceptor{}
	globalInterceptorOrder []string
)

// RegisterInterceptor registers or replaces a global EventInterceptor applied to all NodeEngines.
func RegisterInterceptor(i EventInterceptor) {
	if i == nil || strings.TrimSpace(i.Name()) == "" {
		return
	}
	name := strings.TrimSpace(i.Name())
	globalInterceptorMu.Lock()
	defer globalInterceptorMu.Unlock()
	if _, exists := globalInterceptors[name]; !exists {
		globalInterceptorOrder = append(globalInterceptorOrder, name)
	}
	globalInterceptors[name] = i
}

// UnregisterInterceptor removes a global EventInterceptor by name.
func UnregisterInterceptor(name string) {
	name = strings.TrimSpace(name)
	globalInterceptorMu.Lock()
	defer globalInterceptorMu.Unlock()
	delete(globalInterceptors, name)
	filtered := globalInterceptorOrder[:0]
	for _, n := range globalInterceptorOrder {
		if n != name {
			filtered = append(filtered, n)
		}
	}
	globalInterceptorOrder = filtered
}

// ListInterceptors returns the sorted names of all globally registered EventInterceptors.
func ListInterceptors() []string {
	globalInterceptorMu.RLock()
	defer globalInterceptorMu.RUnlock()
	out := make([]string, 0, len(globalInterceptors))
	for name := range globalInterceptors {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func snapshotGlobalInterceptors() []EventInterceptor {
	globalInterceptorMu.RLock()
	defer globalInterceptorMu.RUnlock()
	if len(globalInterceptorOrder) == 0 {
		return nil
	}
	out := make([]EventInterceptor, 0, len(globalInterceptorOrder))
	for _, name := range globalInterceptorOrder {
		if it, ok := globalInterceptors[name]; ok {
			out = append(out, it)
		}
	}
	return out
}

// AddInterceptor attaches a node-scoped EventInterceptor to this NodeEngine instance.
func (e *NodeEngine) AddInterceptor(i EventInterceptor) {
	if i == nil || strings.TrimSpace(i.Name()) == "" {
		return
	}
	name := strings.TrimSpace(i.Name())
	e.interceptorMu.Lock()
	defer e.interceptorMu.Unlock()
	for idx, existing := range e.interceptors {
		if existing.Name() == name {
			e.interceptors[idx] = i
			return
		}
	}
	e.interceptors = append(e.interceptors, i)
}

// RemoveInterceptor removes a node-scoped EventInterceptor by name.
func (e *NodeEngine) RemoveInterceptor(name string) {
	name = strings.TrimSpace(name)
	e.interceptorMu.Lock()
	defer e.interceptorMu.Unlock()
	out := e.interceptors[:0]
	for _, it := range e.interceptors {
		if it.Name() != name {
			out = append(out, it)
		}
	}
	e.interceptors = out
}

func (e *NodeEngine) activeInterceptors() []EventInterceptor {
	globals := snapshotGlobalInterceptors()
	e.interceptorMu.RLock()
	localCount := len(e.interceptors)
	if localCount == 0 {
		e.interceptorMu.RUnlock()
		return globals
	}
	combined := make([]EventInterceptor, 0, len(globals)+localCount)
	combined = append(combined, globals...)
	combined = append(combined, e.interceptors...)
	e.interceptorMu.RUnlock()
	return combined
}

func (e *NodeEngine) runBeforeEmit(ctx context.Context, evt *model.SyncEvent) (bool, error) {
	list := e.activeInterceptors()
	for _, it := range list {
		proceed, err := it.BeforeEmit(ctx, e.nodeID, evt)
		if err != nil {
			return false, err
		}
		if !proceed {
			return false, nil
		}
	}
	return true, nil
}

func (e *NodeEngine) runBeforeApply(ctx context.Context, evt *model.SyncEvent) (bool, error) {
	list := e.activeInterceptors()
	for _, it := range list {
		proceed, err := it.BeforeApply(ctx, e.nodeID, evt)
		if err != nil {
			return false, err
		}
		if !proceed {
			return false, nil
		}
	}
	return true, nil
}
