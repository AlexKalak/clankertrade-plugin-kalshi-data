package kalshi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
)

// flexTime parses Kalshi timestamps, which arrive as RFC3339 values but may be
// empty or null.
type flexTime struct{ time.Time }

func (t *flexTime) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || bytes.Equal(b, []byte("null")) {
		return nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02"} {
		if parsed, err := time.Parse(layout, s); err == nil {
			t.Time = parsed
			return nil
		}
	}
	return fmt.Errorf("cannot parse time %q", s)
}

func (t *flexTime) timePtr() *time.Time {
	if t == nil || t.IsZero() {
		return nil
	}
	tt := t.Time
	return &tt
}

// externalEvent mirrors the Kalshi event object.
type externalEvent struct {
	EventTicker           string           `json:"event_ticker"`
	SeriesTicker          string           `json:"series_ticker"`
	SubTitle              string           `json:"sub_title"`
	Title                 string           `json:"title"`
	Category              string           `json:"category"`
	FeeTypeOverride       string           `json:"fee_type_override"`
	FeeMultiplierOverride json.Number      `json:"fee_multiplier_override"`
	Markets               []externalMarket `json:"markets"`
}

func (e externalEvent) toDomain() domain.Event {
	return domain.Event{
		EventTicker:           e.EventTicker,
		SeriesTicker:          e.SeriesTicker,
		SubTitle:              e.SubTitle,
		Title:                 e.Title,
		Category:              e.Category,
		FeeTypeOverride:       e.FeeTypeOverride,
		FeeMultiplierOverride: domain.Decimal(e.FeeMultiplierOverride),
	}
}

// externalMarket mirrors the Kalshi market object.
type externalMarket struct {
	Ticker                 string    `json:"ticker"`
	EventTicker            string    `json:"event_ticker"`
	Title                  string    `json:"title"`
	Subtitle               string    `json:"subtitle"`
	YesSubTitle            string    `json:"yes_sub_title"`
	NoSubTitle             string    `json:"no_sub_title"`
	RulesPrimary           string    `json:"rules_primary"`
	RulesSecondary         string    `json:"rules_secondary"`
	EarlyCloseCondition    string    `json:"early_close_condition"`
	SettlementTimerSeconds int       `json:"settlement_timer_seconds"`
	Status                 string    `json:"status"`
	OpenTime               *flexTime `json:"open_time"`
	CloseTime              *flexTime `json:"close_time"`
	LatestExpirationTime   *flexTime `json:"latest_expiration_time"`
}

func (m externalMarket) toDomain() domain.Market {
	return domain.Market{
		Ticker:                 m.Ticker,
		EventTicker:            m.EventTicker,
		Title:                  m.Title,
		Subtitle:               m.Subtitle,
		YesSubTitle:            m.YesSubTitle,
		NoSubTitle:             m.NoSubTitle,
		RulesPrimary:           m.RulesPrimary,
		RulesSecondary:         m.RulesSecondary,
		EarlyCloseCondition:    m.EarlyCloseCondition,
		SettlementTimerSeconds: m.SettlementTimerSeconds,
		Status:                 m.Status,
		OpenTime:               m.OpenTime.timePtr(),
		CloseTime:              m.CloseTime.timePtr(),
		LatestExpirationTime:   m.LatestExpirationTime.timePtr(),
	}
}

// Response envelopes used by the Kalshi REST API.

type marketsResponse struct {
	Markets []externalMarket `json:"markets"`
	Cursor  string           `json:"cursor"`
}

type marketResponse struct {
	Market externalMarket `json:"market"`
}

type eventResponse struct {
	Event externalEvent `json:"event"`
}
