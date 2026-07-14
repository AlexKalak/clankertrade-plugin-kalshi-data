package kalshi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	"github.com/clankertrade/kalshi-data-plugin/internal/repository"
)

type Config struct {
	HTTPBaseURL    string
	WSURL          string
	APIKeyID       string
	PrivateKeyPath string
}

// APIService exposes Kalshi market data. It converts external Kalshi responses
// into domain models and composes the internal WebSocket service for streaming
// order book updates.
type APIService interface {
	FetchMarkets(ctx context.Context) ([]domain.Market, error)
	GetEventByTicker(ctx context.Context, eventTicker string) (domain.Event, error)
	GetMarketByTicker(ctx context.Context, ticker string) (domain.Market, error)
	// SubscribeOrderBook streams the YES order book for a market ticker. The
	// market is fetched first to validate it exists before subscribing.
	SubscribeOrderBook(ctx context.Context, marketTicker string) (<-chan domain.OrderBook, error)
}

type service struct {
	cfg     Config
	client  *http.Client
	signer  *signer
	ws      *websocketService
	events  repository.EventRepository
	markets repository.MarketRepository
}

func New(cfg Config, events repository.EventRepository, markets repository.MarketRepository) (APIService, error) {
	sgn, err := newSigner(cfg.APIKeyID, cfg.PrivateKeyPath)
	if err != nil {
		return nil, err
	}
	return &service{
		cfg:     cfg,
		client:  &http.Client{Timeout: 30 * time.Second},
		signer:  sgn,
		ws:      newWebSocketService(cfg.WSURL, sgn),
		events:  events,
		markets: markets,
	}, nil
}

func (s *service) FetchMarkets(ctx context.Context) ([]domain.Market, error) {
	var resp marketsResponse
	if err := s.getJSON(ctx, "/markets", nil, &resp); err != nil {
		return nil, err
	}
	markets := make([]domain.Market, 0, len(resp.Markets))
	for _, m := range resp.Markets {
		markets = append(markets, m.toDomain())
	}
	return markets, nil
}

func (s *service) GetEventByTicker(ctx context.Context, eventTicker string) (domain.Event, error) {
	if eventTicker == "" {
		return domain.Event{}, fmt.Errorf("eventTicker is required")
	}
	if s.events != nil {
		event, err := s.events.FindByTicker(ctx, eventTicker)
		if err == nil {
			return event, nil
		}
		if err != repository.ErrNotFound {
			return domain.Event{}, err
		}
	}

	query := url.Values{"with_nested_markets": []string{"true"}}
	var resp eventResponse
	if err := s.getJSON(ctx, "/events/"+url.PathEscape(eventTicker), query, &resp); err != nil {
		return domain.Event{}, err
	}

	event := resp.Event.toDomain()
	for _, m := range resp.Event.Markets {
		market := m.toDomain()
		market.EventTicker = event.EventTicker
		event.Markets = append(event.Markets, market)
	}

	if s.events != nil {
		if err := s.events.Upsert(ctx, &event); err != nil {
			return domain.Event{}, err
		}
	}
	if s.markets != nil {
		for i := range event.Markets {
			if err := s.markets.Upsert(ctx, &event.Markets[i]); err != nil {
				return domain.Event{}, err
			}
		}
	}
	return event, nil
}

func (s *service) GetMarketByTicker(ctx context.Context, ticker string) (domain.Market, error) {
	if ticker == "" {
		return domain.Market{}, fmt.Errorf("ticker is required")
	}
	if s.markets != nil {
		market, err := s.markets.FindByTicker(ctx, ticker)
		if err == nil {
			return market, nil
		}
		if err != repository.ErrNotFound {
			return domain.Market{}, err
		}
	}

	var resp marketResponse
	if err := s.getJSON(ctx, "/markets/"+url.PathEscape(ticker), nil, &resp); err != nil {
		return domain.Market{}, err
	}
	if resp.Market.Ticker == "" {
		return domain.Market{}, repository.ErrNotFound
	}
	market := resp.Market.toDomain()
	if s.markets != nil {
		// Ensure the parent event is stored before upserting the market so the
		// market's event_ticker foreign key is satisfied even when the event
		// was never fetched on its own.
		if s.events != nil && market.EventTicker != "" {
			if _, err := s.GetEventByTicker(ctx, market.EventTicker); err != nil {
				return domain.Market{}, err
			}
		}
		if err := s.markets.Upsert(ctx, &market); err != nil {
			return domain.Market{}, err
		}
	}
	return market, nil
}

func (s *service) SubscribeOrderBook(ctx context.Context, marketTicker string) (<-chan domain.OrderBook, error) {
	if _, err := s.GetMarketByTicker(ctx, marketTicker); err != nil {
		return nil, err
	}
	return s.ws.subscribe(ctx, marketTicker)
}

func (s *service) getJSON(ctx context.Context, path string, query url.Values, target interface{}) error {
	requestURL := strings.TrimRight(s.cfg.HTTPBaseURL, "/") + path
	if len(query) > 0 {
		requestURL += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return err
	}
	if err := s.signer.apply(req, req.URL.Path); err != nil {
		return err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("kalshi request failed: %s", resp.Status)
	}
	return json.Unmarshal(body, target)
}
