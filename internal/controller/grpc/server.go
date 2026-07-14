package grpccontroller

import (
	"context"
	"fmt"
	"time"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	bestbidasksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/bestbidask"
	orderbooksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/orderbook"
	pb "github.com/clankertrade/kalshi-data-plugin/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedKalshiDataServiceServer
	orderBooks orderbooksvc.Service
	bestBidAsk bestbidasksvc.Service
}

func New(orderBooks orderbooksvc.Service, bestBidAsk bestbidasksvc.Service) *Server {
	return &Server{orderBooks: orderBooks, bestBidAsk: bestBidAsk}
}

func (s *Server) GetOrderBook(ctx context.Context, req *pb.GetOrderBookRequest) (*pb.OrderBook, error) {
	if req.GetMarketTicker() == "" {
		return nil, status.Error(codes.InvalidArgument, "market_ticker is required")
	}
	outcome, err := outcomeFromPB(req.GetOutcome())
	if err != nil {
		return nil, err
	}
	ob, err := s.orderBooks.Get(ctx, req.GetMarketTicker(), outcome)
	if err != nil {
		return nil, toStatus(err)
	}
	return orderBookToPB(ob), nil
}

func (s *Server) SubscribeToOrderBook(req *pb.SubscribeToOrderBookRequest, stream pb.KalshiDataService_SubscribeToOrderBookServer) error {
	if req.GetMarketTicker() == "" {
		return status.Error(codes.InvalidArgument, "market_ticker is required")
	}
	outcome, err := outcomeFromPB(req.GetOutcome())
	if err != nil {
		return err
	}
	ch, cancel, err := s.orderBooks.Subscribe(stream.Context(), req.GetMarketTicker(), outcome)
	if err != nil {
		return toStatus(err)
	}
	defer cancel()
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case ob, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(orderBookToPB(ob)); err != nil {
				return err
			}
		}
	}
}

func (s *Server) SubscribeToBestBidAskUpdates(req *pb.SubscribeToBestBidAskUpdatesRequest, stream pb.KalshiDataService_SubscribeToBestBidAskUpdatesServer) error {
	if req.GetMarketTicker() == "" {
		return status.Error(codes.InvalidArgument, "market_ticker is required")
	}
	outcome, err := outcomeFromPB(req.GetOutcome())
	if err != nil {
		return err
	}
	ch, cancel, err := s.bestBidAsk.Subscribe(stream.Context(), req.GetMarketTicker(), outcome)
	if err != nil {
		return toStatus(err)
	}
	defer cancel()
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case u, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(bestBidAskToPB(u)); err != nil {
				return err
			}
		}
	}
}

func outcomeFromPB(o pb.OutcomeSide) (domain.Outcome, error) {
	switch o {
	case pb.OutcomeSide_OUTCOME_SIDE_YES:
		return domain.OutcomeYes, nil
	case pb.OutcomeSide_OUTCOME_SIDE_NO:
		return domain.OutcomeNo, nil
	default:
		return "", status.Error(codes.InvalidArgument, "outcome must be YES or NO")
	}
}

func outcomeToPB(o domain.Outcome) pb.OutcomeSide {
	switch o {
	case domain.OutcomeYes:
		return pb.OutcomeSide_OUTCOME_SIDE_YES
	case domain.OutcomeNo:
		return pb.OutcomeSide_OUTCOME_SIDE_NO
	default:
		return pb.OutcomeSide_OUTCOME_SIDE_UNSPECIFIED
	}
}

func orderBookToPB(ob domain.OrderBook) *pb.OrderBook {
	return &pb.OrderBook{
		MarketTicker:    ob.MarketTicker,
		Outcome:         outcomeToPB(ob.OutcomeName),
		LastUpdatedAt:   formatTime(ob.LastUpdatedAt),
		SourceTimestamp: formatTime(ob.SourceTimestamp),
		Bids:            levelsToPB(ob.Bids),
		Asks:            levelsToPB(ob.Asks),
	}
}

func bestBidAskToPB(u domain.BestBidAskUpdate) *pb.BestBidAskUpdate {
	return &pb.BestBidAskUpdate{
		MarketTicker:    u.MarketTicker,
		Outcome:         outcomeToPB(u.OutcomeName),
		BestBid:         levelToPB(u.BestBid),
		BestAsk:         levelToPB(u.BestAsk),
		ChangedAt:       formatTime(u.ChangedAt),
		SourceTimestamp: formatTime(u.SourceTimestamp),
	}
}

func levelsToPB(levels []domain.PriceLevel) []*pb.PriceLevel {
	out := make([]*pb.PriceLevel, 0, len(levels))
	for _, l := range levels {
		ll := l
		out = append(out, levelToPB(&ll))
	}
	return out
}

func levelToPB(l *domain.PriceLevel) *pb.PriceLevel {
	if l == nil {
		return nil
	}
	return &pb.PriceLevel{Price: string(l.Price), Size: string(l.Size)}
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func toStatus(err error) error {
	if err == nil {
		return nil
	}
	return status.Error(codes.NotFound, fmt.Sprintf("%v", err))
}
