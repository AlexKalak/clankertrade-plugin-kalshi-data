package bestbidask

import (
	"context"
	"sync"
	"testing"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	"github.com/clankertrade/kalshi-data-plugin/internal/repository"
)

type fakeRepo struct {
	mu      sync.Mutex
	inserts []domain.BestBidAskUpdate
}

func (r *fakeRepo) Insert(_ context.Context, u *domain.BestBidAskUpdate) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inserts = append(r.inserts, *u)
	return nil
}
func (r *fakeRepo) LatestByMarket(context.Context, string, domain.Outcome) (domain.BestBidAskUpdate, error) {
	return domain.BestBidAskUpdate{}, repository.ErrNotFound
}
func (r *fakeRepo) ListByMarket(context.Context, string, domain.Outcome, int) ([]domain.BestBidAskUpdate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inserts, nil
}
func (r *fakeRepo) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.inserts)
}

// fakeKalshi returns an order book channel that never emits, so ensureTracked's
// background goroutine simply blocks.
type fakeKalshi struct{}

func (fakeKalshi) FetchMarkets(context.Context) ([]domain.Market, error) { return nil, nil }
func (fakeKalshi) GetEventByTicker(context.Context, string) (domain.Event, error) {
	return domain.Event{}, nil
}
func (fakeKalshi) GetMarketByTicker(context.Context, string) (domain.Market, error) {
	return domain.Market{}, nil
}
func (fakeKalshi) SubscribeOrderBook(context.Context, string) (<-chan domain.OrderBook, error) {
	return make(chan domain.OrderBook), nil
}

// TestHandleOrderBook_InsertsOnlyOnChange verifies a best bid/ask update is
// stored only when the best bid or best ask actually changes.
func TestHandleOrderBook_InsertsOnlyOnChange(t *testing.T) {
	repo := &fakeRepo{}
	svc := New(repo, fakeKalshi{})
	_ = svc.Start(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// A YES subscriber must exist so HandleOrderBook computes YES updates.
	if _, _, err := svc.Subscribe(ctx, "MKT-1", domain.OutcomeYes); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	book := domain.OrderBook{
		MarketTicker: "MKT-1",
		OutcomeName:  domain.OutcomeYes,
		Bids:         []domain.PriceLevel{{Price: "40", Size: "100"}},
		Asks:         []domain.PriceLevel{{Price: "60", Size: "200"}},
	}

	if err := svc.HandleOrderBook(context.Background(), book); err != nil {
		t.Fatalf("HandleOrderBook 1: %v", err)
	}
	if got := repo.count(); got != 1 {
		t.Fatalf("after first book: inserts = %d, want 1", got)
	}

	// Identical book: no new record.
	if err := svc.HandleOrderBook(context.Background(), book); err != nil {
		t.Fatalf("HandleOrderBook 2: %v", err)
	}
	if got := repo.count(); got != 1 {
		t.Fatalf("after unchanged book: inserts = %d, want 1", got)
	}

	// Changed best bid: a new record.
	changed := book
	changed.Bids = []domain.PriceLevel{{Price: "41", Size: "100"}}
	if err := svc.HandleOrderBook(context.Background(), changed); err != nil {
		t.Fatalf("HandleOrderBook 3: %v", err)
	}
	if got := repo.count(); got != 2 {
		t.Fatalf("after changed book: inserts = %d, want 2", got)
	}
}
