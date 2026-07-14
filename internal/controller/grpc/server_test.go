package grpccontroller

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	pb "github.com/clankertrade/kalshi-data-plugin/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// fakeOrderBookService lets each test control Get/Subscribe behaviour while
// satisfying the full orderbook service interface.
type fakeOrderBookService struct {
	getFn       func(ctx context.Context, marketTicker string, outcome domain.Outcome) (domain.OrderBook, error)
	subscribeFn func(ctx context.Context, marketTicker string, outcome domain.Outcome) (<-chan domain.OrderBook, func(), error)
}

func (f *fakeOrderBookService) Start(context.Context) error                          { return nil }
func (f *fakeOrderBookService) HandleUpdate(context.Context, domain.OrderBook) error { return nil }
func (f *fakeOrderBookService) Get(ctx context.Context, marketTicker string, outcome domain.Outcome) (domain.OrderBook, error) {
	return f.getFn(ctx, marketTicker, outcome)
}
func (f *fakeOrderBookService) Subscribe(ctx context.Context, marketTicker string, outcome domain.Outcome) (<-chan domain.OrderBook, func(), error) {
	if f.subscribeFn == nil {
		return nil, func() {}, errors.New("not implemented")
	}
	return f.subscribeFn(ctx, marketTicker, outcome)
}

// noopBestBidAskService satisfies the bestbidask service interface.
type noopBestBidAskService struct{}

func (noopBestBidAskService) Start(context.Context) error                             { return nil }
func (noopBestBidAskService) HandleOrderBook(context.Context, domain.OrderBook) error { return nil }
func (noopBestBidAskService) Subscribe(context.Context, string, domain.Outcome) (<-chan domain.BestBidAskUpdate, func(), error) {
	return nil, func() {}, errors.New("not implemented")
}
func (noopBestBidAskService) List(context.Context, string, domain.Outcome, int) ([]domain.BestBidAskUpdate, error) {
	return nil, errors.New("not implemented")
}

func newTestClient(t *testing.T, obSvc *fakeOrderBookService) pb.KalshiDataServiceClient {
	t.Helper()

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	pb.RegisterKalshiDataServiceServer(srv, New(obSvc, noopBestBidAskService{}))

	go func() {
		if err := srv.Serve(lis); err != nil {
			t.Logf("grpc serve: %v", err)
		}
	}()

	dialer := func(context.Context, string) (net.Conn, error) { return lis.Dial() }
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufnet: %v", err)
	}

	t.Cleanup(func() {
		conn.Close()
		srv.Stop()
		lis.Close()
	})

	return pb.NewKalshiDataServiceClient(conn)
}

func TestGetOrderBook_ByMarketTickerAndOutcome(t *testing.T) {
	updatedAt := time.Date(2026, 6, 21, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name        string
		side        pb.OutcomeSide
		wantOutcome domain.Outcome
	}{
		{"YES side", pb.OutcomeSide_OUTCOME_SIDE_YES, domain.OutcomeYes},
		{"NO side", pb.OutcomeSide_OUTCOME_SIDE_NO, domain.OutcomeNo},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotTicker string
			var gotOutcome domain.Outcome

			obSvc := &fakeOrderBookService{
				getFn: func(_ context.Context, marketTicker string, outcome domain.Outcome) (domain.OrderBook, error) {
					gotTicker = marketTicker
					gotOutcome = outcome
					return domain.OrderBook{
						MarketTicker:  marketTicker,
						OutcomeName:   outcome,
						LastUpdatedAt: updatedAt,
						Bids:          []domain.PriceLevel{{Price: "40", Size: "100"}},
						Asks:          []domain.PriceLevel{{Price: "60", Size: "200"}},
					}, nil
				},
			}
			client := newTestClient(t, obSvc)

			resp, err := client.GetOrderBook(context.Background(), &pb.GetOrderBookRequest{
				MarketTicker: "MKT-1",
				Outcome:      tc.side,
			})
			if err != nil {
				t.Fatalf("GetOrderBook: %v", err)
			}

			if gotTicker != "MKT-1" {
				t.Errorf("service marketTicker = %q, want %q", gotTicker, "MKT-1")
			}
			if gotOutcome != tc.wantOutcome {
				t.Errorf("service outcome = %q, want %q", gotOutcome, tc.wantOutcome)
			}
			if resp.GetMarketTicker() != "MKT-1" {
				t.Errorf("market_ticker = %q, want %q", resp.GetMarketTicker(), "MKT-1")
			}
			if resp.GetOutcome() != tc.side {
				t.Errorf("outcome = %v, want %v", resp.GetOutcome(), tc.side)
			}
			if resp.GetLastUpdatedAt() != updatedAt.Format(time.RFC3339Nano) {
				t.Errorf("last_updated_at = %q, want %q", resp.GetLastUpdatedAt(), updatedAt.Format(time.RFC3339Nano))
			}
			if len(resp.GetBids()) != 1 || resp.GetBids()[0].GetPrice() != "40" {
				t.Errorf("bids = %+v, want one level 40/100", resp.GetBids())
			}
		})
	}
}

func TestGetOrderBook_MissingMarketTicker(t *testing.T) {
	called := false
	obSvc := &fakeOrderBookService{
		getFn: func(context.Context, string, domain.Outcome) (domain.OrderBook, error) {
			called = true
			return domain.OrderBook{}, nil
		},
	}
	client := newTestClient(t, obSvc)

	_, err := client.GetOrderBook(context.Background(), &pb.GetOrderBookRequest{
		Outcome: pb.OutcomeSide_OUTCOME_SIDE_YES,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("status = %v, want InvalidArgument", status.Code(err))
	}
	if called {
		t.Error("service Get should not be called without a market ticker")
	}
}

func TestGetOrderBook_InvalidOutcome(t *testing.T) {
	called := false
	obSvc := &fakeOrderBookService{
		getFn: func(context.Context, string, domain.Outcome) (domain.OrderBook, error) {
			called = true
			return domain.OrderBook{}, nil
		},
	}
	client := newTestClient(t, obSvc)

	_, err := client.GetOrderBook(context.Background(), &pb.GetOrderBookRequest{
		MarketTicker: "MKT-1",
		Outcome:      pb.OutcomeSide_OUTCOME_SIDE_UNSPECIFIED,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("status = %v, want InvalidArgument", status.Code(err))
	}
	if called {
		t.Error("service Get should not be called for an invalid outcome")
	}
}

func TestGetOrderBook_NotFound(t *testing.T) {
	obSvc := &fakeOrderBookService{
		getFn: func(context.Context, string, domain.Outcome) (domain.OrderBook, error) {
			return domain.OrderBook{}, errors.New("order book not found")
		},
	}
	client := newTestClient(t, obSvc)

	_, err := client.GetOrderBook(context.Background(), &pb.GetOrderBookRequest{
		MarketTicker: "missing",
		Outcome:      pb.OutcomeSide_OUTCOME_SIDE_YES,
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("status = %v, want NotFound", status.Code(err))
	}
}

func TestSubscribeToOrderBook_StreamsAndCancels(t *testing.T) {
	updates := make(chan domain.OrderBook, 2)
	cancelled := make(chan struct{})

	var gotTicker string
	var gotOutcome domain.Outcome

	obSvc := &fakeOrderBookService{
		subscribeFn: func(_ context.Context, marketTicker string, outcome domain.Outcome) (<-chan domain.OrderBook, func(), error) {
			gotTicker = marketTicker
			gotOutcome = outcome
			cancel := func() {
				select {
				case <-cancelled:
				default:
					close(cancelled)
				}
			}
			return updates, cancel, nil
		},
	}
	client := newTestClient(t, obSvc)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream, err := client.SubscribeToOrderBook(ctx, &pb.SubscribeToOrderBookRequest{
		MarketTicker: "MKT-1",
		Outcome:      pb.OutcomeSide_OUTCOME_SIDE_NO,
	})
	if err != nil {
		t.Fatalf("SubscribeToOrderBook: %v", err)
	}

	updates <- domain.OrderBook{MarketTicker: "MKT-1", OutcomeName: domain.OutcomeNo, Bids: []domain.PriceLevel{{Price: "30", Size: "10"}}}
	updates <- domain.OrderBook{MarketTicker: "MKT-1", OutcomeName: domain.OutcomeNo, Asks: []domain.PriceLevel{{Price: "70", Size: "20"}}}

	first, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv first: %v", err)
	}
	if len(first.GetBids()) != 1 || first.GetBids()[0].GetPrice() != "30" {
		t.Errorf("first update bids = %+v, want one level 30", first.GetBids())
	}

	second, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv second: %v", err)
	}
	if len(second.GetAsks()) != 1 || second.GetAsks()[0].GetPrice() != "70" {
		t.Errorf("second update asks = %+v, want one level 70", second.GetAsks())
	}

	if gotTicker != "MKT-1" {
		t.Errorf("service marketTicker = %q, want %q", gotTicker, "MKT-1")
	}
	if gotOutcome != domain.OutcomeNo {
		t.Errorf("service outcome = %q, want %q", gotOutcome, domain.OutcomeNo)
	}

	cancel()
	if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
		t.Errorf("Recv after cancel = %v, want Canceled", status.Code(err))
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Error("service subscription was not cancelled after stream ended")
	}
}

func TestSubscribeToOrderBook_InvalidOutcome(t *testing.T) {
	called := false
	obSvc := &fakeOrderBookService{
		subscribeFn: func(context.Context, string, domain.Outcome) (<-chan domain.OrderBook, func(), error) {
			called = true
			return nil, func() {}, nil
		},
	}
	client := newTestClient(t, obSvc)

	stream, err := client.SubscribeToOrderBook(context.Background(), &pb.SubscribeToOrderBookRequest{
		MarketTicker: "MKT-1",
		Outcome:      pb.OutcomeSide_OUTCOME_SIDE_UNSPECIFIED,
	})
	if err != nil {
		t.Fatalf("SubscribeToOrderBook: %v", err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Recv = %v, want InvalidArgument", status.Code(err))
	}
	if called {
		t.Error("service Subscribe should not be called for an invalid outcome")
	}
}
