package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

type Event struct {
	Type string `json:"type"`
	Data any    `json:"data"`
	At   string `json:"at"`
}

type Hub struct {
	mu   sync.Mutex
	subs map[string]map[chan Event]struct{}
}

func NewHub() *Hub {
	return &Hub{subs: map[string]map[chan Event]struct{}{}}
}

func (h *Hub) Publish(workspaceID, typ string, data any) {
	ev := Event{Type: typ, Data: data, At: time.Now().UTC().Format(time.RFC3339Nano)}
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs[workspaceID] {
		select {
		case ch <- ev:
		default:
			// Slow consumers are dropped from this event; SSE reconnects and
			// can always reload authoritative state from the REST API.
		}
	}
}

func (h *Hub) Subscribe(workspaceID string) chan Event {
	ch := make(chan Event, 32)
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
	ch := h.Subscribe(workspaceID)
	defer h.Unsubscribe(workspaceID, ch)
	fmt.Fprintf(w, "event: ready\ndata: {\"type\":\"ready\",\"data\":{\"workspaceId\":%q}}\n\n", workspaceID)
	flusher.Flush()
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, b)
			flusher.Flush()
		case <-ticker.C:
			fmt.Fprint(w, ": heartbeat\n\n")
			flusher.Flush()
		}
	}
}
