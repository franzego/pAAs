package logs

import (
	"bytes"
	"sync"
	"time"
)

const (
	defaultMaxHistory = 2000
	defaultSubBuffer  = 256
	defaultEvictTTL   = 30 * time.Minute
)

// Event represents a single structured SSE payload emitted for a deployment.
type Event struct {
	ID        int64     `json:"id"`
	Type      string    `json:"type"` // "log", "status", "done"
	Phase     string    `json:"phase,omitempty"`
	Message   string    `json:"message,omitempty"`
	Status    string    `json:"status,omitempty"`
	Domain    string    `json:"domain,omitempty"`
	Error     string    `json:"error,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

type stream struct {
	mu         sync.Mutex
	nextID     int64
	history    []Event
	subs       map[chan Event]struct{}
	closed     bool
	evictTimer *time.Timer
}

// Hub manages per-deployment log streams with bounded history replay and live
// non-blocking fan-out to SSE subscribers.
type Hub struct {
	maxHistory int
	evictTTL   time.Duration

	mu      sync.RWMutex
	streams map[string]*stream
}

// NewHub creates a Hub with sensible defaults.
func NewHub() *Hub {
	return &Hub{
		maxHistory: defaultMaxHistory,
		evictTTL:   defaultEvictTTL,
		streams:    make(map[string]*stream),
	}
}

func (h *Hub) getOrCreate(deploymentID string) *stream {
	h.mu.RLock()
	st, ok := h.streams[deploymentID]
	h.mu.RUnlock()
	if ok {
		return st
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if st, ok = h.streams[deploymentID]; ok {
		return st
	}
	st = &stream{
		subs: make(map[chan Event]struct{}),
	}
	h.streams[deploymentID] = st
	return st
}

// Publish appends ev to the deployment's history and fans it out to all live subscribers.
// Publishing to a closed stream is a no-op.
func (h *Hub) Publish(deploymentID string, ev Event) {
	st := h.getOrCreate(deploymentID)

	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed {
		return
	}
	h.appendLocked(st, ev)
}

// PublishLog emits a log line event for the given deploy phase.
func (h *Hub) PublishLog(deploymentID, phase, line string) {
	h.Publish(deploymentID, Event{
		Type:    "log",
		Phase:   phase,
		Message: line,
	})
}

// PublishStatus emits a lifecycle state transition event.
func (h *Hub) PublishStatus(deploymentID, phase, status, domain, message string) {
	h.Publish(deploymentID, Event{
		Type:    "status",
		Phase:   phase,
		Status:  status,
		Domain:  domain,
		Message: message,
	})
}

// Close emits a terminal "done" event, closes all subscriber channels, and schedules
// eviction of the closed stream's buffer after evictTTL.
func (h *Hub) Close(deploymentID, finalStatus, domain, errMsg string) {
	st := h.getOrCreate(deploymentID)

	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return
	}
	h.appendLocked(st, Event{
		Type:   "done",
		Status: finalStatus,
		Domain: domain,
		Error:  errMsg,
	})
	st.closed = true
	for ch := range st.subs {
		close(ch)
		delete(st.subs, ch)
	}
	if h.evictTTL > 0 {
		st.evictTimer = time.AfterFunc(h.evictTTL, func() {
			h.evict(deploymentID, st)
		})
	}
	st.mu.Unlock()
}

// Subscribe atomically returns all buffered events with ID > afterID along with a
// live channel for subsequent events. If the stream is already closed, ch is nil
// and closed is true. Callers must always invoke the returned unsubscribe func.
func (h *Hub) Subscribe(deploymentID string, afterID int64) (history []Event, ch <-chan Event, closed bool, unsubscribe func()) {
	h.mu.RLock()
	st, ok := h.streams[deploymentID]
	h.mu.RUnlock()
	if !ok {
		st = h.getOrCreate(deploymentID)
	}

	st.mu.Lock()
	defer st.mu.Unlock()

	for _, ev := range st.history {
		if ev.ID > afterID {
			history = append(history, ev)
		}
	}
	if st.closed {
		return history, nil, true, func() {}
	}

	sub := make(chan Event, defaultSubBuffer)
	st.subs[sub] = struct{}{}

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			st.mu.Lock()
			if _, exists := st.subs[sub]; exists {
				delete(st.subs, sub)
				close(sub)
			}
			st.mu.Unlock()
		})
	}
	return history, sub, false, unsub
}

// HasStream reports whether the hub currently holds a buffer for deploymentID.
func (h *Hub) HasStream(deploymentID string) bool {
	h.mu.RLock()
	_, ok := h.streams[deploymentID]
	h.mu.RUnlock()
	return ok
}

// Writer returns an io.Writer that splits incoming output on newlines and carriage
// returns (such as git progress updates) and publishes each line to deploymentID.
func (h *Hub) Writer(deploymentID, phase string) *LineWriter {
	return &LineWriter{
		hub:          h,
		deploymentID: deploymentID,
		phase:        phase,
	}
}

func (h *Hub) appendLocked(st *stream, ev Event) {
	st.nextID++
	ev.ID = st.nextID
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}

	st.history = append(st.history, ev)
	if len(st.history) > h.maxHistory {
		// Copy to avoid pinning the old backing array indefinitely.
		trimmed := make([]Event, h.maxHistory)
		copy(trimmed, st.history[len(st.history)-h.maxHistory:])
		st.history = trimmed
	}

	for ch := range st.subs {
		select {
		case ch <- ev:
		default:
			// Slow consumer: never stall the build pipeline.
		}
	}
}

func (h *Hub) evict(deploymentID string, target *stream) {
	h.mu.Lock()
	if h.streams[deploymentID] == target {
		delete(h.streams, deploymentID)
	}
	h.mu.Unlock()
}

// LineWriter adapts an io.Writer (such as exec.Cmd Stdout/Stderr) into line-by-line
// log events on a Hub.
type LineWriter struct {
	hub          *Hub
	deploymentID string
	phase        string

	mu  sync.Mutex
	buf bytes.Buffer
}

func (w *LineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, b := range p {
		if b == '\n' || b == '\r' {
			w.flushLineLocked()
			continue
		}
		w.buf.WriteByte(b)
	}
	return len(p), nil
}

// Flush emits any remaining buffered partial line.
func (w *LineWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.flushLineLocked()
}

func (w *LineWriter) flushLineLocked() {
	if w.buf.Len() == 0 {
		return
	}
	line := w.buf.String()
	w.buf.Reset()
	w.hub.PublishLog(w.deploymentID, w.phase, line)
}
