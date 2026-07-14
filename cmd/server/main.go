package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/clankertrade/kalshi-data-plugin/internal/config"
	grpccontroller "github.com/clankertrade/kalshi-data-plugin/internal/controller/grpc"
	httpcontroller "github.com/clankertrade/kalshi-data-plugin/internal/controller/http"
	"github.com/clankertrade/kalshi-data-plugin/internal/database"
	"github.com/clankertrade/kalshi-data-plugin/internal/repository"
	bestbidasksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/bestbidask"
	kalshisvc "github.com/clankertrade/kalshi-data-plugin/internal/service/kalshi"
	listeningsvc "github.com/clankertrade/kalshi-data-plugin/internal/service/listening"
	orderbooksvc "github.com/clankertrade/kalshi-data-plugin/internal/service/orderbook"
	pb "github.com/clankertrade/kalshi-data-plugin/proto"
	"github.com/joho/godotenv"
	"google.golang.org/grpc"
)

func main() {
	godotenv.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		log.Fatalf("invalid config: %v", err)
	}

	db, err := database.Open(cfg.Database)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	if err := repository.AutoMigrate(db); err != nil {
		log.Fatalf("migrate database: %v", err)
	}

	repos := repository.NewGormRepositories(db)

	kalshi, err := kalshisvc.New(kalshisvc.Config{
		HTTPBaseURL:    cfg.Kalshi.HTTPBaseURL,
		WSURL:          cfg.Kalshi.WSURL,
		APIKeyID:       cfg.Kalshi.APIKeyID,
		PrivateKeyPath: cfg.Kalshi.PrivateKeyPath,
	}, repos.Events, repos.Markets)
	if err != nil {
		log.Fatalf("create kalshi service: %v", err)
	}

	orderBooks := orderbooksvc.New(kalshi, repos.OrderBooks)
	bestBidAsk := bestbidasksvc.New(repos.BestBidAsk, kalshi)
	if err := orderBooks.Start(ctx); err != nil {
		log.Fatalf("start order book service: %v", err)
	}
	if err := bestBidAsk.Start(ctx); err != nil {
		log.Fatalf("start best bid ask service: %v", err)
	}
	listening := listeningsvc.New(repos.Listening, repos.Markets, orderBooks, bestBidAsk, kalshi)
	if err := listening.Start(ctx); err != nil {
		log.Fatalf("start listening service: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterKalshiDataServiceServer(grpcServer, grpccontroller.New(orderBooks, bestBidAsk))

	listener, err := net.Listen("tcp", cfg.GRPC.Address)
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}
	go func() {
		log.Printf("gRPC server listening on %s", cfg.GRPC.Address)
		if err := grpcServer.Serve(listener); err != nil {
			log.Printf("grpc server stopped: %v", err)
		}
	}()

	var httpServer *http.Server
	if cfg.HTTP.Enabled {
		httpServer = &http.Server{
			Addr:    cfg.HTTP.Address,
			Handler: httpcontroller.New(orderBooks, bestBidAsk, listening, kalshi).Handler(),
		}
		go func() {
			log.Printf("HTTP server listening on %s", cfg.HTTP.Address)
			if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("http server stopped: %v", err)
			}
		}()
	}

	<-ctx.Done()
	log.Printf("shutting down")
	grpcServer.GracefulStop()
	if httpServer != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}
}
