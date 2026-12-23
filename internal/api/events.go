package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type Event struct {
	ID   uint64 `json:"id,omitempty"`
	Type string `json:"type"`
	Data any    `json:"data"`
	At   string `json:"at"`
}

type Hub struct {
	mu      sync.Mutex
	subs    map[string]map[chan Event]struct{}
	history map[string][]Event
	nextID  uint64
}

func NewHub() *Hub {
	return &Hub{subs: map[string]map[chan Event]struct{}{}, history: map[string][]Event{}}
}

const hubHistoryLimit = 1000

func (h *Hub) Publish(workspaceID, typ string, data any) {
	ev := Event{Type: typ, Data: data, At: time.Now().UTC().Format(time.RFC3339Nano)}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.nextID++
	ev.ID = h.nextID
	hist := append(h.history[workspaceID], ev)
	if len(hist) > hubHistoryLimit {
		hist = hist[len(hist)-hubHistoryLimit:]
	}
	h.history[workspaceID] = hist
	for ch := range h.subs[workspaceID] {
		select {
		case ch <- ev:
		default:
			// Disconnect a slow subscriber so EventSource replays the gap.
			delete(h.subs[workspaceID], ch)
			close(ch)
		}
	}
}

func (h *Hub) Subscribe(workspaceID string) chan Event {
	ch := make(chan Event, 64)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs[workspaceID] == nil {
		h.subs[workspaceID] = map[chan Event]struct{}{}
	}
	h.subs[workspaceID][ch] = struct{}{}
	return ch
}

func (h *Hub) Unsubscribe(workspaceID string, ch chan Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if m := h.subs[workspaceID]; m != nil {
		delete(m, ch)
		if len(m) == 0 {
			delete(h.subs, workspaceID)
		}
	}
}

func (h *Hub) HistoryAfter(workspaceID string, afterID uint64) []Event {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := []Event{}
	for _, ev := range h.history[workspaceID] {
		if ev.ID > afterID {
			out = append(out, ev)
		}
	}
	return out
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, ev Event) {
	b, _ := json.Marshal(ev)
	if ev.ID > 0 {
		fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.ID, ev.Type, b)
	} else {
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, b)
	}
	flusher.Flush()
}

func (h *Hub) ServeSSE(w http.ResponseWriter, r *http.Request, workspaceID string) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	lastID := uint64(0)
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		lastID, _ = strconv.ParseUint(v, 10, 64)
	} else if v := r.URL.Query().Get("after"); v != "" {
		lastID, _ = strconv.ParseUint(v, 10, 64)
	}
	ch := h.Subscribe(workspaceID)
	h.mu.Lock()
	if lastID > h.nextID {
		lastID = 0
	}
	h.mu.Unlock()
	defer h.Unsubscribe(workspaceID, ch)
	fmt.Fprintf(w, "event: ready\ndata: {\"type\":\"ready\",\"data\":{\"workspaceId\":%q}}\n\n", workspaceID)
	flusher.Flush()
	// Replay persisted/in-memory events missed during disconnect.
	for _, ev := range h.HistoryAfter(workspaceID, lastID) {
		writeSSE(w, flusher, ev)
		lastID = ev.ID
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev, open := <-ch:
			if !open {
				return
			}
			if ev.ID > 0 && ev.ID <= lastID {
				continue
			}
			writeSSE(w, flusher, ev)
			if ev.ID > lastID {
				lastID = ev.ID
			}
		case <-ticker.C:
			fmt.Fprint(w, ": heartbeat\n\n")
			flusher.Flush()
		}
	}
}
