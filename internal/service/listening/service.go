// Package listening manages the set of markets the plugin automatically
// subscribes to. Listening markets are persisted in the listening_markets table
// so they are restored and re-subscribed on every startup.
package listening

import (
	"context"
	"log"
	"sync"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	"github.com/clankertrade/kalshi-data-plugin/internal/repository"
	bestbidasksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/bestbidask"
	kalshisvc "github.com/clankertrade/kalshi-data-plugin/internal/service/kalshi"
	orderbooksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/orderbook"
)

type Service interface {
	// Start loads all persisted listening markets and subscribes to their order
	// book and best bid/ask streams using ctx as the subscription lifetime.
	Start(ctx context.Context) error
	// Add persists a listening market and immediately subscribes to both its
	// order book and best bid/ask streams.
	Add(ctx context.Context, market domain.ListeningMarket) error
	// Remove deletes a listening market and cancels its live subscriptions.
	Remove(ctx context.Context, market domain.ListeningMarket) error
	// MarketStatus returns the outcomes of a single market (by market ticker)
	// annotated with whether each is a listening market.
	MarketStatus(ctx context.Context, marketTicker string) ([]domain.ListeningMarketStatus, error)
	// MarketsForEvent resolves the event by ticker and returns every market
	// outcome of the event annotated with whether it is a listening market.
	MarketsForEvent(ctx context.Context, eventTicker string) ([]domain.ListeningMarketStatus, error)
	// ListeningMarkets resolves every persisted listening market to its full
	// market and returns the distinct markets currently being listened to.
	ListeningMarkets(ctx context.Context) ([]domain.Market, error)
}

type service struct {
	repo       repository.ListeningMarketRepository
	markets    repository.MarketRepository
	orderBooks orderbooksvc.Service
	bestBidAsk bestbidasksvc.Service
	kalshi     kalshisvc.APIService

	svcCtx context.Context

	// subs holds, per listening market, the cancel func that stops its order
	// book and best bid/ask subscriptions.
	subsMu sync.Mutex
	subs   map[string]context.CancelFunc
}

func New(repo repository.ListeningMarketRepository, markets repository.MarketRepository, orderBooks orderbooksvc.Service, bestBidAsk bestbidasksvc.Service, kalshi kalshisvc.APIService) Service {
	return &service{repo: repo, markets: markets, orderBooks: orderBooks, bestBidAsk: bestBidAsk, kalshi: kalshi, subs: map[string]context.CancelFunc{}}
}

func (s *service) Start(ctx context.Context) error {
	s.svcCtx = ctx

	markets, err := s.repo.List(ctx)
	if err != nil {
		return err
	}
	for _, m := range markets {
		s.listen(m)
	}
	return nil
}

func (s *service) Add(ctx context.Context, market domain.ListeningMarket) error {
	if err := s.repo.Add(ctx, &market); err != nil {
		return err
	}
	s.listen(market)
	return nil
}

func (s *service) Remove(ctx context.Context, market domain.ListeningMarket) error {
	if err := s.repo.Remove(ctx, market); err != nil {
		return err
	}
	key := statusKey(market)
	s.subsMu.Lock()
	if cancel, ok := s.subs[key]; ok {
		cancel()
		delete(s.subs, key)
	}
	s.subsMu.Unlock()
	return nil
}

func (s *service) MarketStatus(ctx context.Context, marketTicker string) ([]domain.ListeningMarketStatus, error) {
	return s.statuses(ctx, marketCandidates(marketTicker))
}

func (s *service) MarketsForEvent(ctx context.Context, eventTicker string) ([]domain.ListeningMarketStatus, error) {
	event, err := s.kalshi.GetEventByTicker(ctx, eventTicker)
	if err != nil {
		return nil, err
	}

	candidates := make([]domain.ListeningMarket, 0, len(event.Markets)*2)
	for _, m := range event.Markets {
		candidates = append(candidates, marketCandidates(m.Ticker)...)
	}
	return s.statuses(ctx, candidates)
}

func (s *service) ListeningMarkets(ctx context.Context) ([]domain.Market, error) {
	listening, err := s.repo.List(ctx)
	if err != nil {
		return nil, err
	}

	tickers := make([]string, 0, len(listening))
	seen := make(map[string]struct{}, len(listening))
	for _, lm := range listening {
		if _, ok := seen[lm.MarketTicker]; ok {
			continue
		}
		seen[lm.MarketTicker] = struct{}{}
		tickers = append(tickers, lm.MarketTicker)
	}
	return s.markets.ListByTickers(ctx, tickers)
}

// marketCandidates returns the YES and NO listening-market candidates for a
// market ticker.
func marketCandidates(marketTicker string) []domain.ListeningMarket {
	return []domain.ListeningMarket{
		{MarketTicker: marketTicker, Outcome: domain.OutcomeYes},
		{MarketTicker: marketTicker, Outcome: domain.OutcomeNo},
	}
}

// statuses checks, in a single query, which candidates are registered as
// listening markets and returns each candidate annotated accordingly.
func (s *service) statuses(ctx context.Context, candidates []domain.ListeningMarket) ([]domain.ListeningMarketStatus, error) {
	existing, err := s.repo.ExistingListeningMarkets(ctx, candidates)
	if err != nil {
		return nil, err
	}
	listening := make(map[string]struct{}, len(existing))
	for _, e := range existing {
		listening[statusKey(e)] = struct{}{}
	}

	statuses := make([]domain.ListeningMarketStatus, 0, len(candidates))
	for _, c := range candidates {
		_, ok := listening[statusKey(c)]
		statuses = append(statuses, domain.ListeningMarketStatus{MarketTicker: c.MarketTicker, Outcome: c.Outcome, Listening: ok})
	}
	return statuses, nil
}

func statusKey(m domain.ListeningMarket) string {
	return m.MarketTicker + "|" + string(m.Outcome)
}

// ctx returns the service-level subscription context, falling back to the
// background context if Start has not run yet.
func (s *service) ctx() context.Context {
	if s.svcCtx != nil {
		return s.svcCtx
	}
	return context.Background()
}

// listen opens the order book and best bid/ask subscriptions for a market under
// a dedicated cancellable context, so Remove can later stop them. It is a no-op
// if the market is already being listened to.
func (s *service) listen(m domain.ListeningMarket) {
	key := statusKey(m)
	s.subsMu.Lock()
	if _, ok := s.subs[key]; ok {
		s.subsMu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(s.ctx())
	s.subs[key] = cancel
	s.subsMu.Unlock()

	s.listenOrderBook(ctx, m)
	s.listenBestBidAsk(ctx, m)
}

// listenOrderBook opens a long-lived order book subscription and drains it; the
// subscription itself drives WebSocket tracking and persistence.
func (s *service) listenOrderBook(ctx context.Context, m domain.ListeningMarket) {
	ch, _, err := s.orderBooks.Subscribe(ctx, m.MarketTicker, m.Outcome)
	if err != nil {
		log.Printf("listening: subscribe order book market_ticker=%s: %v", m.MarketTicker, err)
		return
	}
	go func() {
		for range ch {
		}
	}()
}

// listenBestBidAsk opens a long-lived best bid/ask subscription and drains it;
// the subscription itself drives WebSocket tracking and persistence.
func (s *service) listenBestBidAsk(ctx context.Context, m domain.ListeningMarket) {
	ch, _, err := s.bestBidAsk.Subscribe(ctx, m.MarketTicker, m.Outcome)
	if err != nil {
		log.Printf("listening: subscribe best bid/ask market_ticker=%s: %v", m.MarketTicker, err)
		return
	}
	go func() {
		for range ch {
		}
	}()
}
