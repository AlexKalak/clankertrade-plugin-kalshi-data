// Package bestbidask serves stored best bid/ask updates over REST.
//
//	GET /bestbidask?marketTicker=...&outcome=YES|NO&limit=N
package bestbidask

import (
	"net/http"
	"strconv"

	"github.com/clankertrade/kalshi-data-plugin/internal/controller/http/shared"
	bestbidasksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/bestbidask"
)

// defaultLimit caps the number of returned updates when no limit is given.
const defaultLimit = 100

type Handler struct {
	bestBidAsk bestbidasksvc.Service
}

func New(bestBidAsk bestbidasksvc.Service) *Handler {
	return &Handler{bestBidAsk: bestBidAsk}
}

// Register mounts the REST route onto mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/bestbidask", h.handleList)
}

// handleList returns stored best bid/ask updates for a market and outcome,
// newest first.
func (h *Handler) handleList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	marketTicker, outcome, err := shared.ParseTarget(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	limit := parseLimit(r.URL.Query().Get("limit"))

	updates, err := h.bestBidAsk.List(r.Context(), marketTicker, outcome, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	shared.WriteJSON(w, updates)
}

func parseLimit(raw string) int {
	if raw == "" {
		return defaultLimit
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 0 {
		return defaultLimit
	}
	// limit=0 means no limit (the repository returns all rows for limit <= 0).
	return limit
}
