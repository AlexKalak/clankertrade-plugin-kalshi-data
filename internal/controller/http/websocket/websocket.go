// Package websocket exposes the order book and best bid/ask streams over
// WebSocket connections.
//
//	GET /ws/orderbook   — streams order book snapshots as JSON
//	GET /ws/bestbidask  — streams best bid/ask updates as JSON
//
// Both require marketTicker and outcome (YES/NO) query parameters.
package websocket

import (
	"context"
	"net/http"

	"github.com/clankertrade/kalshi-data-plugin/internal/controller/http/shared"
	bestbidasksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/bestbidask"
	orderbooksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/orderbook"
	gws "github.com/gorilla/websocket"
)

type Handler struct {
	orderBooks orderbooksvc.Service
	bestBidAsk bestbidasksvc.Service
	upgrader   gws.Upgrader
}

func New(orderBooks orderbooksvc.Service, bestBidAsk bestbidasksvc.Service) *Handler {
	return &Handler{
		orderBooks: orderBooks,
		bestBidAsk: bestBidAsk,
		upgrader:   gws.Upgrader{CheckOrigin: func(*http.Request) bool { return true }},
	}
}

// Register mounts the WebSocket routes onto mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/ws/orderbook", h.handleOrderBook)
	mux.HandleFunc("/ws/bestbidask", h.handleBestBidAsk)
}

func (h *Handler) handleOrderBook(w http.ResponseWriter, r *http.Request) {
	marketTicker, outcome, err := shared.ParseTarget(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go awaitClose(conn, cancel)

	ch, unsubscribe, err := h.orderBooks.Subscribe(ctx, marketTicker, outcome)
	if err != nil {
		writeError(conn, err)
		return
	}
	defer unsubscribe()

	stream(ctx, conn, ch)
}

func (h *Handler) handleBestBidAsk(w http.ResponseWriter, r *http.Request) {
	marketTicker, outcome, err := shared.ParseTarget(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go awaitClose(conn, cancel)

	ch, unsubscribe, err := h.bestBidAsk.Subscribe(ctx, marketTicker, outcome)
	if err != nil {
		writeError(conn, err)
		return
	}
	defer unsubscribe()

	stream(ctx, conn, ch)
}

// stream forwards every value from ch to the WebSocket as JSON until the
// context is cancelled (client disconnect) or the channel closes.
func stream[T any](ctx context.Context, conn *gws.Conn, ch <-chan T) {
	for {
		select {
		case <-ctx.Done():
			return
		case v, ok := <-ch:
			if !ok {
				return
			}
			if err := conn.WriteJSON(v); err != nil {
				return
			}
		}
	}
}

// awaitClose blocks reading from the connection so client-initiated closes (and
// control frames) are detected, then cancels the subscription.
func awaitClose(conn *gws.Conn, cancel context.CancelFunc) {
	defer cancel()
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

func writeError(conn *gws.Conn, err error) {
	_ = conn.WriteJSON(map[string]string{"error": err.Error()})
}
