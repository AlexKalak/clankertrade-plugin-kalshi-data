// Package httpcontroller wires the HTTP WebSocket and REST sub-handlers into a
// single router.
//
//	GET  /ws/orderbook       — streams order book snapshots as JSON (WebSocket)
//	GET  /ws/bestbidask      — streams best bid/ask updates as JSON (WebSocket)
//	GET  /bestbidask         — returns stored best bid/ask updates as JSON (REST)
//	GET  /events             — returns a single event by ticker as JSON (REST)
//	POST /listening-markets  — registers a market for auto-subscription (REST)
package httpcontroller

import (
	"net/http"

	bestbidaskrest "github.com/clankertrade/kalshi-data-plugin/internal/controller/http/rest/bestbidask"
	eventsrest "github.com/clankertrade/kalshi-data-plugin/internal/controller/http/rest/events"
	listeningrest "github.com/clankertrade/kalshi-data-plugin/internal/controller/http/rest/listening"
	marketsrest "github.com/clankertrade/kalshi-data-plugin/internal/controller/http/rest/markets"
	"github.com/clankertrade/kalshi-data-plugin/internal/controller/http/websocket"
	bestbidasksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/bestbidask"
	kalshisvc "github.com/clankertrade/kalshi-data-plugin/internal/service/kalshi"
	listeningsvc "github.com/clankertrade/kalshi-data-plugin/internal/service/listening"
	orderbooksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/orderbook"
)

type Server struct {
	orderBooks orderbooksvc.Service
	bestBidAsk bestbidasksvc.Service
	listening  listeningsvc.Service
	kalshi     kalshisvc.APIService
}

func New(orderBooks orderbooksvc.Service, bestBidAsk bestbidasksvc.Service, listening listeningsvc.Service, kalshi kalshisvc.APIService) *Server {
	return &Server{orderBooks: orderBooks, bestBidAsk: bestBidAsk, listening: listening, kalshi: kalshi}
}

// Handler builds the router and mounts every sub-handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	websocket.New(s.orderBooks, s.bestBidAsk).Register(mux)
	bestbidaskrest.New(s.bestBidAsk).Register(mux)
	eventsrest.New(s.kalshi).Register(mux)
	marketsrest.New(s.kalshi).Register(mux)
	listeningrest.New(s.listening).Register(mux)
	return mux
}
