package repository

import (
	"context"
	"errors"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
)

var ErrNotFound = errors.New("not found")

type EventRepository interface {
	Upsert(ctx context.Context, event *domain.Event) error
	FindByTicker(ctx context.Context, eventTicker string) (domain.Event, error)
}

type MarketRepository interface {
	Upsert(ctx context.Context, market *domain.Market) error
	FindByTicker(ctx context.Context, ticker string) (domain.Market, error)
	// ListByTickers returns, in a single query ordered by event ticker, every
	// market whose ticker is in the given tickers.
	ListByTickers(ctx context.Context, tickers []string) ([]domain.Market, error)
}

type OrderBookRepository interface {
	UpsertByMarketTicker(ctx context.Context, orderBook *domain.OrderBook) error
	FindByMarketTicker(ctx context.Context, marketTicker string) (domain.OrderBook, error)
}

type BestBidAskRepository interface {
	Insert(ctx context.Context, update *domain.BestBidAskUpdate) error
	LatestByMarket(ctx context.Context, marketTicker string, outcome domain.Outcome) (domain.BestBidAskUpdate, error)
	ListByMarket(ctx context.Context, marketTicker string, outcome domain.Outcome, limit int) ([]domain.BestBidAskUpdate, error)
}

type ListeningMarketRepository interface {
	Add(ctx context.Context, market *domain.ListeningMarket) error
	// Remove deletes the listening market identified by market ticker + outcome.
	// Removing a non-existent market is not an error.
	Remove(ctx context.Context, market domain.ListeningMarket) error
	List(ctx context.Context) ([]domain.ListeningMarket, error)
	// ExistingListeningMarkets returns, in a single query, the subset of the
	// given candidates that are registered as listening markets. A candidate
	// matches a stored row by market ticker + outcome.
	ExistingListeningMarkets(ctx context.Context, candidates []domain.ListeningMarket) ([]domain.ListeningMarket, error)
}

type SyncStateRepository interface {
	Upsert(ctx context.Context, state *domain.SyncState) error
}
