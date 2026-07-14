// Package markets exposes a single endpoint for market getting
//
//	POST /markets
//	  body: {"tokenId":"..."}                       — by token ID, or
//	        {"conditionId":"...","outcome":"YES|NO"} — by condition + outcome
package markets

import (
	"net/http"

	"github.com/clankertrade/kalshi-data-plugin/internal/controller/http/shared"
	kalshisvc "github.com/clankertrade/kalshi-data-plugin/internal/service/kalshi"
)

type Handler struct {
	kalshisvc kalshisvc.APIService
}

func New(kalshisvc kalshisvc.APIService) *Handler {
	return &Handler{kalshisvc: kalshisvc}
}

// Register mounts the REST routes onto mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/markets", h.handle)
}

func (h *Handler) handle(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.handleGet(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleGet returns the outcomes of a single market (resolved by condition ID)
// annotated with whether each is a listening market.
func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	ticker := r.URL.Query().Get("ticker")
	if ticker == "" {
		http.Error(w, "conditionId is required", http.StatusBadRequest)
		return
	}

	market, err := h.kalshisvc.GetMarketByTicker(r.Context(), ticker)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	shared.WriteJSON(w, market)
}
