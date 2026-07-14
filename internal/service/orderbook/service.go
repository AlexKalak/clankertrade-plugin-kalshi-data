package orderbook

import (
	"context"
	"errors"
	"log"
	"sync"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	"github.com/clankertrade/kalshi-data-plugin/internal/repository"
	kalshisvc "github.com/clankertrade/kalshi-data-plugin/internal/service/kalshi"
)

// Service stores the latest order book per market ticker and fans order book
// updates out to in-memory subscribers. Only the YES book is stored; NO views
// are derived on demand via domain.OrderBook.ForOutcome.
type Service interface {
	Start(ctx context.Context) error
	HandleUpdate(ctx context.Context, ob domain.OrderBook) error
	Get(ctx context.Context, marketTicker string, outcome domain.Outcome) (domain.OrderBook, error)
	Subscribe(ctx context.Context, marketTicker string, outcome domain.Outcome) (<-chan domain.OrderBook, func(), error)
}

type subscriber struct {
	ch      chan domain.OrderBook
	outcome domain.Outcome
}

type service struct {
	kalshi     kalshisvc.APIService
	orderBooks repository.OrderBookRepository

	svcCtx context.Context

	trackedMu      sync.Mutex
	trackedTickers map[string]struct{}

	subscribersMu sync.RWMutex
	subscribers   map[string]map[*subscriber]struct{}
}

func New(kalshi kalshisvc.APIService, orderBooks repository.OrderBookRepository) Service {
	return &service{
		kalshi:         kalshi,
		orderBooks:     orderBooks,
		trackedTickers: map[string]struct{}{},
		subscribers:    map[string]map[*subscriber]struct{}{},
	}
}

// Start stores the service-level context used for background kalshi subscriptions.
func (s *service) Start(ctx context.Context) error {
	s.svcCtx = ctx
	return nil
}

// HandleUpdate stores the latest YES order book and publishes it (transformed
// per subscriber outcome) to subscribers.
func (s *service) HandleUpdate(ctx context.Context, ob domain.OrderBook) error {
	if err := s.orderBooks.UpsertByMarketTicker(ctx, &ob); err != nil {
		return err
	}
	s.publish(ob)
	return nil
}

func (s *service) Get(ctx context.Context, marketTicker string, outcome domain.Outcome) (domain.OrderBook, error) {
	ob, err := s.orderBooks.FindByMarketTicker(ctx, marketTicker)
	if err != nil {
		return domain.OrderBook{}, err
	}
	return ob.ForOutcome(outcome), nil
}

func (s *service) Subscribe(ctx context.Context, marketTicker string, outcome domain.Outcome) (<-chan domain.OrderBook, func(), error) {
	sub := &subscriber{ch: make(chan domain.OrderBook, 16), outcome: outcome}

	s.subscribersMu.Lock()
	if s.subscribers[marketTicker] == nil {
		s.subscribers[marketTicker] = map[*subscriber]struct{}{}
	}
	s.subscribers[marketTicker][sub] = struct{}{}
	s.subscribersMu.Unlock()

	// Replay the latest stored order book so a new subscriber gets the current
	// snapshot immediately instead of waiting for the next update.
	if ob, err := s.orderBooks.FindByMarketTicker(ctx, marketTicker); err == nil {
		select {
		case sub.ch <- ob.ForOutcome(outcome):
		default:
		}
	} else if !errors.Is(err, repository.ErrNotFound) {
		log.Printf("orderbook: load latest market_ticker=%s: %v", marketTicker, err)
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

// ensureTracked subscribes to the kalshi WebSocket for marketTicker if not
// already tracking it, persisting and republishing every YES book it receives.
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
		log.Printf("orderbook: subscribe kalshi market_ticker=%s: %v", marketTicker, err)
		delete(s.trackedTickers, marketTicker)
		return
	}
	go func() {
		for ob := range wsCh {
			if err := s.HandleUpdate(svcCtx, ob); err != nil {
				log.Printf("orderbook: handle update market_ticker=%s: %v", marketTicker, err)
			}
		}
	}()
}

func (s *service) publish(ob domain.OrderBook) {
	s.subscribersMu.RLock()
	defer s.subscribersMu.RUnlock()
	for sub := range s.subscribers[ob.MarketTicker] {
		select {
		case sub.ch <- ob.ForOutcome(sub.outcome):
		default:
		}
	}
}
