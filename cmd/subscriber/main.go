// Command subscriber is a standalone gRPC client that subscribes to best
// bid/ask updates for a single Kalshi market and logs them.
//
// The market ticker may be passed as the first argument; otherwise the
// defaultMarketTicker constant is used. It opens a streaming
// SubscribeToBestBidAskUpdates RPC against the running gRPC server for the
// market's YES outcome.
//
// Run with the gRPC server already up:
//
//	go run ./cmd/subscriber [MARKET_TICKER]
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/clankertrade/kalshi-data-plugin/internal/config"
	pb "github.com/clankertrade/kalshi-data-plugin/proto"
	"github.com/joho/godotenv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// defaultMarketTicker is used when no ticker argument is provided.
const defaultMarketTicker = "KXWCGAME-26JUN22ARGAUT-ARG"

func main() {
	godotenv.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg := config.Load()

	marketTicker := defaultMarketTicker
	if len(os.Args) > 1 && os.Args[1] != "" {
		marketTicker = strings.ToUpper(os.Args[1])
	}

	// Connect to the gRPC server.
	conn, err := grpc.NewClient(grpcTarget(cfg.GRPC.Address), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("connect grpc %s: %v", cfg.GRPC.Address, err)
	}
	defer conn.Close()
	client := pb.NewKalshiDataServiceClient(conn)

	log.Printf("subscribing to best bid/ask updates for market %s (YES)", marketTicker)
	subscribe(ctx, client, marketTicker, pb.OutcomeSide_OUTCOME_SIDE_YES)

	log.Printf("shutting down")
}

// subscribe opens a streaming SubscribeToBestBidAskUpdates RPC and logs every
// update until the context is cancelled or the stream ends.
func subscribe(ctx context.Context, client pb.KalshiDataServiceClient, marketTicker string, outcome pb.OutcomeSide) {
	fmt.Println("Subscribing to market: ", marketTicker, outcomeName(outcome))
	stream, err := client.SubscribeToBestBidAskUpdates(ctx, &pb.SubscribeToBestBidAskUpdatesRequest{
		MarketTicker: marketTicker,
		Outcome:      outcome,
	})
	if err != nil {
		log.Printf("[%s %s] subscribe: %v", marketTicker, outcomeName(outcome), err)
		return
	}

	for {
		u, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[%s %s] stream closed: %v", marketTicker, outcomeName(outcome), err)
			return
		}
		log.Printf("[%s %s] bestBid=%s bestAsk=%s changedAt=%s",
			marketTicker, outcomeName(outcome),
			levelString(u.GetBestBid()), levelString(u.GetBestAsk()), u.GetChangedAt())
	}
}

func levelString(level *pb.PriceLevel) string {
	if level == nil {
		return "-"
	}
	return level.GetPrice() + "@" + level.GetSize()
}

func outcomeName(o pb.OutcomeSide) string {
	switch o {
	case pb.OutcomeSide_OUTCOME_SIDE_YES:
		return "YES"
	case pb.OutcomeSide_OUTCOME_SIDE_NO:
		return "NO"
	default:
		return "UNSPECIFIED"
	}
}

// grpcTarget turns a listen address like ":9091" into a dial target.
func grpcTarget(addr string) string {
	if len(addr) > 0 && addr[0] == ':' {
		return "localhost" + addr
	}
	return addr
}
