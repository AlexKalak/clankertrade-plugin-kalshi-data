// Package listening exposes a single endpoint that registers a market as a
// listening market over REST. A registered market is persisted and subscribed
// for both order book and best bid/ask updates.
//
//	POST /listening-markets
//	  body: {"marketTicker":"...","outcome":"YES|NO"}
//
//	DELETE /listening-markets?marketTicker=...&outcome=YES|NO
//	  unregisters a listening market and cancels its subscriptions
//
//	GET /listening-markets?ticker=...
//	  returns the outcomes of a single market (by market ticker) annotated with
//	  whether each is a listening market
//
//	GET /listening-markets/for-event?ticker=...
//	  returns every market outcome of the event (by event ticker) annotated with
//	  whether it is a listening market
//
//	GET /listening-markets/all
//	  returns the full markets currently being listened to
package listening

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/clankertrade/kalshi-data-plugin/internal/controller/http/shared"
	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	listeningsvc "github.com/clankertrade/kalshi-data-plugin/internal/service/listening"
)

type Handler struct {
	listening listeningsvc.Service
}

func New(listening listeningsvc.Service) *Handler {
	return &Handler{listening: listening}
}

// Register mounts the REST routes onto mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/listening-markets", h.handle)
	mux.HandleFunc("/listening-markets/for-event", h.handleForEvent)
	mux.HandleFunc("/listening-markets/all", h.handleAll)
}

// handleAll returns the full markets currently being listened to.
func (h *Handler) handleAll(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	markets, err := h.listening.ListeningMarkets(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	shared.WriteJSON(w, markets)
}

// handle dispatches by HTTP method: GET returns a single market's listening
// status, POST registers a new listening market, DELETE unregisters one.
func (h *Handler) handle(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.handleGet(w, r)
	case http.MethodPost:
		h.handleCreate(w, r)
	case http.MethodDelete:
		h.handleDelete(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleDelete unregisters a listening market, identified by market ticker +
// outcome, and cancels its subscriptions.
func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request) {
	marketTicker, outcome, err := shared.ParseTarget(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	market := domain.ListeningMarket{MarketTicker: marketTicker, Outcome: outcome}
	if err := h.listening.Remove(r.Context(), market); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// handleGet returns the outcomes of a single market (by market ticker)
// annotated with whether each is a listening market.
func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	ticker := strings.ToUpper(r.URL.Query().Get("ticker"))
	if ticker == "" {
		http.Error(w, "ticker is required", http.StatusBadRequest)
		return
	}

	statuses, err := h.listening.MarketStatus(r.Context(), ticker)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	shared.WriteJSON(w, statuses)
}

// handleForEvent returns every market outcome of an event (resolved by event
// ticker) annotated with whether it is a listening market.
func (h *Handler) handleForEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	ticker := strings.ToUpper(r.URL.Query().Get("ticker"))
	if ticker == "" {
		http.Error(w, "ticker is required", http.StatusBadRequest)
		return
	}

	statuses, err := h.listening.MarketsForEvent(r.Context(), ticker)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	shared.WriteJSON(w, statuses)
}

type createRequest struct {
	MarketTicker string `json:"marketTicker"`
	Outcome      string `json:"outcome"`
}

// handleCreate registers a market for both order book and best bid/ask
// listening and starts subscribing to it immediately.
func (h *Handler) handleCreate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req createRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}

	market, err := parseMarket(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := h.listening.Add(r.Context(), market); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
	shared.WriteJSON(w, market)
}

// parseMarket validates the body and builds a listening market identified by
// market ticker + outcome.
func parseMarket(req createRequest) (domain.ListeningMarket, error) {
	if req.MarketTicker == "" {
		return domain.ListeningMarket{}, shared.BadRequestError("marketTicker is required")
	}
	marketTicker := strings.ToUpper(req.MarketTicker)
	switch strings.ToUpper(req.Outcome) {
	case "YES":
		return domain.ListeningMarket{MarketTicker: marketTicker, Outcome: domain.OutcomeYes}, nil
	case "NO":
		return domain.ListeningMarket{MarketTicker: marketTicker, Outcome: domain.OutcomeNo}, nil
	default:
		return domain.ListeningMarket{}, shared.BadRequestError("outcome must be YES or NO")
	}
}
