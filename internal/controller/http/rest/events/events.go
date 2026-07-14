// Package events serves Kalshi events over REST.
//
//	GET /events?ticker=...
package events

import (
	"net/http"
	"strings"

	"github.com/clankertrade/kalshi-data-plugin/internal/controller/http/shared"
	kalshisvc "github.com/clankertrade/kalshi-data-plugin/internal/service/kalshi"
)

type Handler struct {
	kalshi kalshisvc.APIService
}

func New(kalshi kalshisvc.APIService) *Handler {
	return &Handler{kalshi: kalshi}
}

// Register mounts the REST route onto mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/events", h.handleGet)
}

// handleGet returns a single event resolved by ticker.
func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	ticker := strings.ToUpper(r.URL.Query().Get("ticker"))
	if ticker == "" {
		http.Error(w, "ticker is required", http.StatusBadRequest)
		return
	}

	event, err := h.kalshi.GetEventByTicker(r.Context(), ticker)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	shared.WriteJSON(w, event)
}
