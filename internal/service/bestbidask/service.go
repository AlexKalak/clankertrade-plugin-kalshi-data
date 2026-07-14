package bestbidask

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	"github.com/clankertrade/kalshi-data-plugin/internal/repository"
	kalshisvc "github.com/clankertrade/kalshi-data-plugin/internal/service/kalshi"
)

// Service detects best bid/ask changes per market ticker and outcome, storing a
// historical record only when the value changes and streaming updates to
// subscribers.
type Service interface {
	Start(ctx context.Context) error
	HandleOrderBook(ctx context.Context, ob domain.OrderBook) error
	Subscribe(ctx context.Context, marketTicker string, outcome domain.Outcome) (<-chan domain.BestBidAskUpdate, func(), error)
	List(ctx context.Context, marketTicker string, outcome domain.Outcome, limit int) ([]domain.BestBidAskUpdate, error)
}

type subscriber struct {
	ch      chan domain.BestBidAskUpdate
	outcome domain.Outcome
}

type service struct {
	repo   repository.BestBidAskRepository
	kalshi kalshisvc.APIService

	svcCtx context.Context

	trackedMu      sync.Mutex
	trackedTickers map[string]struct{}

	latestMu sync.Mutex
	latest   map[string]bestBidAskSnapshot

	subscribersMu sync.RWMutex
	subscribers   map[string]map[*subscriber]struct{}
}

type bestBidAskSnapshot struct {
	bestBid *domain.PriceLevel
	bestAsk *domain.PriceLevel
}

func New(repo repository.BestBidAskRepository, kalshi kalshisvc.APIService) Service {
	return &service{
		repo:           repo,
		kalshi:         kalshi,
		trackedTickers: map[string]struct{}{},
		latest:         map[string]bestBidAskSnapshot{},
		subscribers:    map[string]map[*subscriber]struct{}{},
	}
}

// Start stores the service-level context used for background kalshi subscriptions.
func (s *service) Start(ctx context.Context) error {
	s.svcCtx = ctx
	return nil
}

// HandleOrderBook receives a YES order book and, for every outcome currently
// subscribed for the market, records a best bid/ask update when it changed.
func (s *service) HandleOrderBook(ctx context.Context, yesBook domain.OrderBook) error {
	for _, outcome := range s.subscribedOutcomes(yesBook.MarketTicker) {
		book := yesBook.ForOutcome(outcome)
		update := domain.BestBidAskUpdate{
			MarketTicker:    book.MarketTicker,
			OutcomeName:     outcome,
			BestBid:         book.BestBid(),
			BestAsk:         book.BestAsk(),
			ChangedAt:       time.Now().UTC(),
			SourceTimestamp: book.SourceTimestamp,
		}

		key := book.MarketTicker + "|" + string(outcome)
		s.latestMu.Lock()
		latest, ok := s.latest[key]
		if ok && priceLevelEqual(latest.bestBid, update.BestBid) && priceLevelEqual(latest.bestAsk, update.BestAsk) {
			s.latestMu.Unlock()
			continue
		}
		if err := s.repo.Insert(ctx, &update); err != nil {
			s.latestMu.Unlock()
			return err
		}
		s.latest[key] = bestBidAskSnapshot{bestBid: clonePriceLevel(update.BestBid), bestAsk: clonePriceLevel(update.BestAsk)}
		s.latestMu.Unlock()

		s.publish(update)
	}
	return nil
}

func (s *service) Subscribe(ctx context.Context, marketTicker string, outcome domain.Outcome) (<-chan domain.BestBidAskUpdate, func(), error) {
	sub := &subscriber{ch: make(chan domain.BestBidAskUpdate, 16), outcome: outcome}

	s.subscribersMu.Lock()
	if s.subscribers[marketTicker] == nil {
		s.subscribers[marketTicker] = map[*subscriber]struct{}{}
	}
	s.subscribers[marketTicker][sub] = struct{}{}
	s.subscribersMu.Unlock()

	// Replay the latest known best bid/ask so a new subscriber gets the
	// current state immediately instead of waiting for the next change.
	if updates, err := s.repo.ListByMarket(ctx, marketTicker, outcome, 1); err != nil {
		log.Printf("bestbidask: load latest market_ticker=%s outcome=%s: %v", marketTicker, outcome, err)
	} else if len(updates) > 0 {
		select {
		case sub.ch <- updates[0]:
		default:
		}
	}

	s.ensureTracked(marketTicker)

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			s.subscribersMu.Lock()
			delete(s.subscribers[marketTicker], sub)
			close(sub.ch)
			s.subscribersMu.Unlock()
		})
	}
	go func() { <-ctx.Done(); cancel() }()
	return sub.ch, cancel, nil
}

// List returns stored best bid/ask updates for a market and outcome, newest first.
func (s *service) List(ctx context.Context, marketTicker string, outcome domain.Outcome, limit int) ([]domain.BestBidAskUpdate, error) {
	return s.repo.ListByMarket(ctx, marketTicker, outcome, limit)
}

// ensureTracked subscribes to the kalshi WebSocket for marketTicker if not
// already tracking it.
func (s *service) ensureTracked(marketTicker string) {
	s.trackedMu.Lock()
	defer s.trackedMu.Unlock()
	if _, ok := s.trackedTickers[marketTicker]; ok {
		return
	}
	s.trackedTickers[marketTicker] = struct{}{}

	svcCtx := s.svcCtx
	if svcCtx == nil {
		svcCtx = context.Background()
	}
	wsCh, err := s.kalshi.SubscribeOrderBook(svcCtx, marketTicker)
	if err != nil {
		log.Printf("bestbidask: subscribe kalshi market_ticker=%s: %v", marketTicker, err)
		delete(s.trackedTickers, marketTicker)
		return
	}
	go func() {
		for ob := range wsCh {
			if err := s.HandleOrderBook(svcCtx, ob); err != nil {
				log.Printf("bestbidask: handle order book market_ticker=%s: %v", marketTicker, err)
			}
		}
	}()
}

// subscribedOutcomes returns the distinct outcomes currently subscribed for a
// market ticker.
func (s *service) subscribedOutcomes(marketTicker string) []domain.Outcome {
	s.subscribersMu.RLock()
	defer s.subscribersMu.RUnlock()
	seen := map[domain.Outcome]struct{}{}
	for sub := range s.subscribers[marketTicker] {
		seen[sub.outcome] = struct{}{}
	}
	outcomes := make([]domain.Outcome, 0, len(seen))
	for o := range seen {
		outcomes = append(outcomes, o)
	}
	return outcomes
}

func (s *service) publish(u domain.BestBidAskUpdate) {
	s.subscribersMu.RLock()
	defer s.subscribersMu.RUnlock()
	for sub := range s.subscribers[u.MarketTicker] {
		if sub.outcome != u.OutcomeName {
			continue
		}
		select {
		case sub.ch <- u:
		default:
		}
	}
}

func priceLevelEqual(a, b *domain.PriceLevel) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Price == b.Price && a.Size == b.Size
}

func clonePriceLevel(level *domain.PriceLevel) *domain.PriceLevel {
	if level == nil {
		return nil
	}
	cloned := *level
	return &cloned
}
