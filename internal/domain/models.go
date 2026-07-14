package domain

import (
	"math"
	"sort"
	"strconv"
	"time"
)

// Decimal is a decimal-safe string representation of a price or size. Kalshi
// quotes prices as integer cents (1–99) and sizes as integer contract counts,
// but we keep them as strings so no binary floating point precision is lost in
// storage or transport.
type Decimal string

// maxPriceDollars is the full price of a Kalshi contract in dollars. A YES
// position and a NO position at complementary prices always sum to this value,
// which is what lets the NO order book be derived from the YES order book.
const maxPriceDollars = 1.0

// decimalPrecision is the number of fractional units retained when normalizing
// prices and sizes. 1e6 keeps values accurate to a millionth, so sub-cent
// prices (0.342) and fractional sizes are preserved.
const decimalPrecision = 1e6

type Outcome string

const (
	OutcomeYes Outcome = "YES"
	OutcomeNo  Outcome = "NO"
)

// Event represents a Kalshi event that groups one or more related markets.
type Event struct {
	ID                    string
	EventTicker           string
	SeriesTicker          string
	SubTitle              string
	Title                 string
	Category              string
	FeeTypeOverride       string
	FeeMultiplierOverride Decimal
	Markets               []Market
	CreatedAt             time.Time
	UpdatedAt             time.Time
}

// Market represents a specific Kalshi prediction question. Binary markets have
// YES and NO outcomes; the order book is shared between them because the NO
// book is just the reversed YES book.
type Market struct {
	ID                     string
	Ticker                 string
	EventTicker            string
	Title                  string
	Subtitle               string
	YesSubTitle            string
	NoSubTitle             string
	RulesPrimary           string
	RulesSecondary         string
	EarlyCloseCondition    string
	SettlementTimerSeconds int
	Status                 string
	OpenTime               *time.Time
	CloseTime              *time.Time
	LatestExpirationTime   *time.Time
	CreatedAt              time.Time
	UpdatedAt              time.Time
}

type PriceLevel struct {
	Price Decimal `json:"price"`
	Size  Decimal `json:"size"`
}

// OrderBook holds the latest known order book for a market outcome. The plugin
// stores only the YES book per market ticker; the NO book is derived on demand
// via ForOutcome.
type OrderBook struct {
	ID           string
	MarketTicker string
	OutcomeName  Outcome
	// LastUpdatedAt is when this server received/applied the update.
	LastUpdatedAt time.Time
	// SourceTimestamp is the time Kalshi reported for this update (from the
	// WebSocket ts_ms field). Zero if Kalshi sent no timestamp.
	SourceTimestamp time.Time
	Bids            []PriceLevel
	Asks            []PriceLevel
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

func (o OrderBook) BestBid() *PriceLevel {
	if len(o.Bids) == 0 {
		return nil
	}
	best := o.Bids[0]
	return &best
}

func (o OrderBook) BestAsk() *PriceLevel {
	if len(o.Asks) == 0 {
		return nil
	}
	best := o.Asks[0]
	return &best
}

// ForOutcome returns the order book as seen from the requested outcome.
//
// The stored book is always the YES book (bids sorted descending, asks sorted
// ascending). For NO, every YES bid at price p is a NO ask at price (100 - p)
// and every YES ask at price p is a NO bid at (100 - p), so the two sides are
// swapped and the prices complemented.
func (o OrderBook) ForOutcome(outcome Outcome) OrderBook {
	if outcome != OutcomeNo {
		out := o
		out.OutcomeName = OutcomeYes
		return out
	}

	out := o
	out.OutcomeName = OutcomeNo
	out.Bids = complementLevels(o.Asks, true)
	out.Asks = complementLevels(o.Bids, false)
	return out
}

// complementLevels maps each level price p to (1 - p) dollars, preserving size,
// then re-sorts: descending for bids, ascending for asks.
func complementLevels(levels []PriceLevel, descending bool) []PriceLevel {
	out := make([]PriceLevel, 0, len(levels))
	for _, l := range levels {
		out = append(out, PriceLevel{Price: ComplementPrice(l.Price), Size: l.Size})
	}
	sort.Slice(out, func(i, j int) bool {
		pi, _ := strconv.ParseFloat(string(out[i].Price), 64)
		pj, _ := strconv.ParseFloat(string(out[j].Price), 64)
		if descending {
			return pi > pj
		}
		return pi < pj
	})
	return out
}

// ComplementPrice returns (1 - price) in dollars: the equivalent price for the
// opposite outcome. Sub-cent precision (e.g. 0.342 → 0.658) is preserved.
// Non-numeric prices are returned unchanged.
func ComplementPrice(price Decimal) Decimal {
	f, err := strconv.ParseFloat(string(price), 64)
	if err != nil {
		return price
	}
	return FormatDecimal(maxPriceDollars - f)
}

// NormalizePrice rounds a dollar price string to the supported precision and
// returns its canonical shortest representation, so equal prices that arrive in
// different textual forms ("0.34", "0.340") share a single key.
func NormalizePrice(s string) (Decimal, bool) {
	return parseDecimal(s)
}

// NormalizeSize rounds a size string to the supported precision and returns its
// canonical shortest representation. Sizes may be fractional.
func NormalizeSize(s string) (Decimal, bool) {
	return parseDecimal(s)
}

func parseDecimal(s string) (Decimal, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return "", false
	}
	return FormatDecimal(f), true
}

// FormatDecimal rounds a value to decimalPrecision and formats it as the
// shortest decimal string that round-trips. Used for both prices and sizes.
func FormatDecimal(f float64) Decimal {
	rounded := math.Round(f*decimalPrecision) / decimalPrecision
	return Decimal(strconv.FormatFloat(rounded, 'f', -1, 64))
}

// BestBidAskUpdate is recorded only when the best bid or best ask changes for a
// market outcome. Updates are stored historically.
type BestBidAskUpdate struct {
	ID           string
	MarketTicker string
	OutcomeName  Outcome
	BestBid      *PriceLevel
	BestAsk      *PriceLevel
	// ChangedAt is when this server detected the change.
	ChangedAt time.Time
	// SourceTimestamp is the time Kalshi reported for the order book that
	// produced this change. Zero if Kalshi sent no timestamp.
	SourceTimestamp time.Time
	CreatedAt       time.Time
}

// ListeningMarket identifies a market the plugin automatically subscribes to on
// startup, by MarketTicker and Outcome. Listening markets are persisted so they
// are restored on every startup.
type ListeningMarket struct {
	ID           string
	MarketTicker string
	Outcome      Outcome
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// ListeningMarketStatus reports, for a market outcome of an event, whether it is
// currently registered as a listening market.
type ListeningMarketStatus struct {
	MarketTicker string  `json:"marketTicker"`
	Outcome      Outcome `json:"outcome"`
	Listening    bool    `json:"listening"`
}

// SyncState tracks the progress of background sync/collection jobs.
type SyncState struct {
	ID              string
	Source          string
	SyncType        string
	Status          string
	LastStartedAt   *time.Time
	LastCompletedAt *time.Time
	LastError       string
	Cursor          string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}
