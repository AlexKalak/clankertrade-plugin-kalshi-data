package kalshi

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	"github.com/gorilla/websocket"
)

// wsCommand is an outbound command sent to the Kalshi WebSocket.
type wsCommand struct {
	ID     int            `json:"id"`
	Cmd    string         `json:"cmd"`
	Params wsCommandParam `json:"params"`
}

type wsCommandParam struct {
	Channels      []string `json:"channels"`
	MarketTickers []string `json:"market_tickers"`
}

// wsEnvelope is the common shape of inbound Kalshi WebSocket messages.
type wsEnvelope struct {
	Type string          `json:"type"`
	Msg  json.RawMessage `json:"msg"`
}

type wsSnapshot struct {
	MarketTicker string     `json:"market_ticker"`
	Yes          [][]string `json:"yes_dollars_fp"`
	No           [][]string `json:"no_dollars_fp"`
	TsMs         int64      `json:"ts_ms"`
	Ts           string     `json:"ts"`
}

func (s wsSnapshot) sourceTime() time.Time { return kalshiTime(s.TsMs, s.Ts) }

type wsDelta struct {
	MarketTicker string `json:"market_ticker"`
	Price        string `json:"price_dollars"`
	Delta        string `json:"delta_fp"`
	Side         string `json:"side"` // "yes" or "no"
	TsMs         int64  `json:"ts_ms"`
	Ts           string `json:"ts"`
}

func (d wsDelta) sourceTime() time.Time { return kalshiTime(d.TsMs, d.Ts) }

// kalshiTime resolves the timestamp Kalshi reported for an order book message.
// It prefers ts_ms (Unix milliseconds, the current field) and falls back to ts
// (an RFC3339 string, deprecated). It returns the zero time when neither is set.
func kalshiTime(tsMs int64, ts string) time.Time {
	if tsMs > 0 {
		return time.UnixMilli(tsMs).UTC()
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if parsed, err := time.Parse(layout, ts); err == nil {
			return parsed.UTC()
		}
	}
	return time.Time{}
}

// sizeFixedPointScale is the fixed-point scale Kalshi uses for level sizes:
// sizes are always exact to two decimals, so we store them as integer hundredths
// (size * 100). Accumulating deltas as int64 avoids the binary floating-point
// drift that would otherwise build up on markets with many delta messages.
const sizeFixedPointScale = 100

// obState holds the in-memory yes/no resting order quantities for one market,
// keyed by canonical dollar price string (so sub-cent prices such as "0.342"
// are preserved). Sizes are kept as int64 hundredths (see sizeFixedPointScale)
// so repeated delta accumulation stays exact.
type obState struct {
	yes map[string]int64
	no  map[string]int64
	// sourceTime is the Kalshi-reported timestamp of the most recent snapshot or
	// delta applied to this state. Zero if Kalshi sent no timestamp.
	sourceTime time.Time
}

type websocketService struct {
	url    string
	signer *signer

	startOnce sync.Once

	cmdIDMu sync.Mutex
	cmdID   int

	activeTickersMu sync.Mutex
	activeTickers   map[string]struct{}

	connMu sync.Mutex
	conn   *websocket.Conn

	stateMu sync.Mutex
	state   map[string]*obState

	subscribersMu sync.RWMutex
	subscribers   map[string]map[chan domain.OrderBook]struct{}
}

func newWebSocketService(wsURL string, sgn *signer) *websocketService {
	return &websocketService{
		url:           wsURL,
		signer:        sgn,
		activeTickers: map[string]struct{}{},
		state:         map[string]*obState{},
		subscribers:   map[string]map[chan domain.OrderBook]struct{}{},
	}
}

func (s *websocketService) subscribe(ctx context.Context, marketTicker string) (<-chan domain.OrderBook, error) {
	s.activeTickersMu.Lock()
	isNew := false
	if _, ok := s.activeTickers[marketTicker]; !ok {
		s.activeTickers[marketTicker] = struct{}{}
		isNew = true
	}
	s.activeTickersMu.Unlock()

	ch := make(chan domain.OrderBook, 16)
	s.subscribersMu.Lock()
	if s.subscribers[marketTicker] == nil {
		s.subscribers[marketTicker] = map[chan domain.OrderBook]struct{}{}
	}
	s.subscribers[marketTicker][ch] = struct{}{}
	s.subscribersMu.Unlock()

	log.Printf("kalshi websocket subscription registered market_ticker=%s", marketTicker)

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			s.subscribersMu.Lock()
			delete(s.subscribers[marketTicker], ch)
			close(ch)
			s.subscribersMu.Unlock()
		})
	}
	go func() { <-ctx.Done(); cancel() }()

	// If this is a new ticker and the connection is live, subscribe now.
	// On reconnect, all active tickers are re-subscribed automatically.
	if isNew {
		s.connMu.Lock()
		conn := s.conn
		s.connMu.Unlock()
		if conn != nil {
			if err := s.sendSubscription(conn, []string{marketTicker}); err != nil {
				log.Printf("kalshi websocket send subscription error market_ticker=%s: %v", marketTicker, err)
			}
		}
	}

	s.startOnce.Do(func() { go s.reconnectLoop(ctx) })

	return ch, nil
}

func (s *websocketService) reconnectLoop(ctx context.Context) {
	backoff := time.Second
	for {
		if err := s.connect(ctx); err != nil && ctx.Err() == nil {
			log.Printf("kalshi websocket disconnected: %v — reconnecting in %s", err, backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				if backoff < 30*time.Second {
					backoff *= 2
				}
			}
		}
		if ctx.Err() != nil {
			return
		}
		backoff = time.Second
	}
}

func (s *websocketService) connect(ctx context.Context) error {
	header := http.Header{}
	if s.signer != nil {
		if u, err := url.Parse(s.url); err == nil {
			if hdrs, err := s.signer.headers(http.MethodGet, u.Path); err == nil {
				for k, v := range hdrs {
					header.Set(k, v)
				}
			} else {
				log.Printf("kalshi websocket signing error: %v", err)
			}
		}
	}

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, s.url, header)
	if err != nil {
		return err
	}
	defer conn.Close()

	s.connMu.Lock()
	s.conn = conn
	s.connMu.Unlock()
	defer func() {
		s.connMu.Lock()
		s.conn = nil
		s.connMu.Unlock()
	}()

	s.activeTickersMu.Lock()
	tickers := make([]string, 0, len(s.activeTickers))
	for t := range s.activeTickers {
		tickers = append(tickers, t)
	}
	s.activeTickersMu.Unlock()

	if len(tickers) > 0 {
		if err := s.sendSubscription(conn, tickers); err != nil {
			return err
		}
	}

	log.Printf("kalshi websocket connected url=%s tickers=%d", s.url, len(tickers))

	for {
		_, msgRaw, err := conn.ReadMessage()
		if err != nil {
			return err
		}

		var env wsEnvelope
		if err := json.Unmarshal(msgRaw, &env); err != nil {
			log.Printf("kalshi websocket unmarshal error: %v", err)
			continue
		}
		s.handleMessage(env)
	}
}

func (s *websocketService) nextCommandID() int {
	s.cmdIDMu.Lock()
	defer s.cmdIDMu.Unlock()
	s.cmdID++
	return s.cmdID
}

func (s *websocketService) sendSubscription(conn *websocket.Conn, tickers []string) error {
	cmd := wsCommand{
		ID:  s.nextCommandID(),
		Cmd: "subscribe",
		Params: wsCommandParam{
			Channels:      []string{"orderbook_delta"},
			MarketTickers: tickers,
		},
	}
	return conn.WriteJSON(cmd)
}

func (s *websocketService) handleMessage(env wsEnvelope) {
	fmt.Println("handling ", string(env.Msg))
	switch env.Type {
	case "orderbook_snapshot":
		var snap wsSnapshot
		if err := json.Unmarshal(env.Msg, &snap); err != nil {
			log.Printf("kalshi websocket snapshot decode error: %v", err)
			return
		}
		s.handleSnapshot(snap)
	case "orderbook_delta":
		var delta wsDelta
		if err := json.Unmarshal(env.Msg, &delta); err != nil {
			log.Printf("kalshi websocket delta decode error: %v", err)
			return
		}
		s.handleDelta(delta)
	}
}

func (s *websocketService) handleSnapshot(snap wsSnapshot) {
	s.stateMu.Lock()
	st := &obState{yes: map[string]int64{}, no: map[string]int64{}}
	for _, lvl := range snap.Yes {
		if price, size, ok := parseLevel(lvl); ok {
			st.yes[price] = size
		}
	}
	for _, lvl := range snap.No {
		if price, size, ok := parseLevel(lvl); ok {
			st.no[price] = size
		}
	}
	st.sourceTime = snap.sourceTime()
	s.state[snap.MarketTicker] = st
	ob := buildYesOrderBook(snap.MarketTicker, st)
	s.stateMu.Unlock()

	s.publish(ob)
}

func (s *websocketService) handleDelta(delta wsDelta) {
	normalized, okP := domain.NormalizePrice(delta.Price)
	size, okS := parseSize(delta.Delta)
	if !okP || !okS {
		log.Printf("kalshi websocket delta parse error: price=%q delta=%q", delta.Price, delta.Delta)
		return
	}
	price := string(normalized)

	s.stateMu.Lock()
	st, ok := s.state[delta.MarketTicker]
	if !ok {
		// No snapshot yet; cannot apply a delta.
		s.stateMu.Unlock()
		return
	}
	levels := st.yes
	if delta.Side == "no" {
		levels = st.no
	}
	levels[price] += size
	if levels[price] <= 0 {
		delete(levels, price)
	}
	st.sourceTime = delta.sourceTime()
	ob := buildYesOrderBook(delta.MarketTicker, st)
	s.stateMu.Unlock()

	s.publish(ob)
}

// parseLevel parses a [priceDollars, size] string pair into a canonical dollar
// price string and a fixed-point size in integer hundredths.
func parseLevel(lvl []string) (price string, size int64, ok bool) {
	if len(lvl) != 2 {
		return "", 0, false
	}
	normalized, okP := domain.NormalizePrice(lvl[0])
	size, okS := parseSize(lvl[1])
	return string(normalized), size, okP && okS
}

// parseSize parses a size/delta string (a value exact to two decimals) into
// integer hundredths, so it can be accumulated without floating-point drift.
func parseSize(s string) (int64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, false
	}
	return int64(math.Round(f * sizeFixedPointScale)), true
}

// buildYesOrderBook converts in-memory state to the YES domain order book.
//
// YES bids are the resting yes orders (sorted descending). YES asks are derived
// from the resting no orders: a no order at dollar price p is an offer to sell
// yes at (1 - p). Must be called with stateMu held.
func buildYesOrderBook(marketTicker string, st *obState) domain.OrderBook {
	bids := make([]domain.PriceLevel, 0, len(st.yes))
	for price, size := range st.yes {
		if size <= 0 {
			// A resting level with zero (or negative) size is not a real
			// level; Kalshi snapshots can include them, so skip them here.
			continue
		}
		bids = append(bids, priceLevel(domain.Decimal(price), size))
	}
	sortLevels(bids, true)

	asks := make([]domain.PriceLevel, 0, len(st.no))
	for price, size := range st.no {
		if size <= 0 {
			continue
		}
		asks = append(asks, priceLevel(domain.ComplementPrice(domain.Decimal(price)), size))
	}
	sortLevels(asks, false)

	return domain.OrderBook{
		MarketTicker:    marketTicker,
		OutcomeName:     domain.OutcomeYes,
		LastUpdatedAt:   time.Now().UTC(),
		SourceTimestamp: st.sourceTime,
		Bids:            bids,
		Asks:            asks,
	}
}

// priceLevel builds a domain price level, converting the fixed-point size back
// from integer hundredths to its canonical decimal-dollar string.
func priceLevel(price domain.Decimal, size int64) domain.PriceLevel {
	return domain.PriceLevel{Price: price, Size: domain.FormatDecimal(float64(size) / sizeFixedPointScale)}
}

func sortLevels(levels []domain.PriceLevel, descending bool) {
	sort.Slice(levels, func(i, j int) bool {
		pi, _ := strconv.ParseFloat(string(levels[i].Price), 64)
		pj, _ := strconv.ParseFloat(string(levels[j].Price), 64)
		if descending {
			return pi > pj
		}
		return pi < pj
	})
}

func (s *websocketService) publish(ob domain.OrderBook) {
	s.subscribersMu.RLock()
	defer s.subscribersMu.RUnlock()
	for ch := range s.subscribers[ob.MarketTicker] {
		select {
		case ch <- ob:
		default:
		}
	}
}
