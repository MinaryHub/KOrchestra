package syncbus

import (
	"sync"

	"github.com/MinaryHub/KOrchestra/internal/store"
)

// Bus distributes real-time TwinPatchEvents to connected department clients (SSE / MCP notifications).
type Bus struct {
	mu   sync.RWMutex
	subs map[uint64]*subscriber
	next uint64
}

type subscriber struct {
	projectID int64 // 0 means all projects
	ch        chan store.TwinPatchEvent
}

// New creates a new real-time SyncBus.
func New() *Bus {
	return &Bus{
		subs: make(map[uint64]*subscriber),
	}
}

// Subscribe registers a listener for a project (or 0 for all projects) and returns a channel + cancel func.
func (b *Bus) Subscribe(projectID int64, bufSize int) (<-chan store.TwinPatchEvent, func()) {
	if bufSize <= 0 {
		bufSize = 64
	}
	b.mu.Lock()
	b.next++
	id := b.next
	ch := make(chan store.TwinPatchEvent, bufSize)
	b.subs[id] = &subscriber{projectID: projectID, ch: ch}
	b.mu.Unlock()

	cancel := func() {
		b.mu.Lock()
		if sub, ok := b.subs[id]; ok {
			delete(b.subs, id)
			close(sub.ch)
		}
		b.mu.Unlock()
	}
	return ch, cancel
}

// Publish fans out a patch event to all matching subscribers without blocking writers.
func (b *Bus) Publish(ev store.TwinPatchEvent) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, sub := range b.subs {
		if sub.projectID != 0 && sub.projectID != ev.ProjectID {
			continue
		}
		select {
		case sub.ch <- ev:
		default:
			// Slow consumer will recover via DeltaSince(last_seq).
		}
	}
}

// SubscriberCount returns the number of active real-time listeners.
func (b *Bus) SubscriberCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subs)
}
