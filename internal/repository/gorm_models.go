package repository

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"time"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
)

type PriceLevels []domain.PriceLevel

func (p PriceLevels) Value() (driver.Value, error)  { b, err := json.Marshal(p); return string(b), err }
func (p *PriceLevels) Scan(value interface{}) error { return scanJSON(value, p) }

func scanJSON(value interface{}, target interface{}) error {
	if value == nil {
		return nil
	}
	switch v := value.(type) {
	case []byte:
		return json.Unmarshal(v, target)
	case string:
		return json.Unmarshal([]byte(v), target)
	default:
		return fmt.Errorf("unsupported JSON scan type %T", value)
	}
}

type EventModel struct {
	ID                    string `gorm:"primaryKey;type:uuid;default:gen_random_uuid()"`
	EventTicker           string `gorm:"uniqueIndex"`
	SeriesTicker          string `gorm:"index"`
	SubTitle              string
	Title                 string
	Category              string `gorm:"index"`
	FeeTypeOverride       string
	FeeMultiplierOverride string
	Markets               []MarketModel `gorm:"foreignKey:EventTicker;references:EventTicker"`
	CreatedAt             time.Time
	UpdatedAt             time.Time
}

type MarketModel struct {
	ID                     string `gorm:"primaryKey;type:uuid;default:gen_random_uuid()"`
	Ticker                 string `gorm:"uniqueIndex"`
	EventTicker            string `gorm:"index"`
	Title                  string
	Subtitle               string
	YesSubTitle            string
	NoSubTitle             string
	RulesPrimary           string
	RulesSecondary         string
	EarlyCloseCondition    string
	SettlementTimerSeconds int
	Status                 string `gorm:"index"`
	OpenTime               *time.Time
	CloseTime              *time.Time
	LatestExpirationTime   *time.Time
	CreatedAt              time.Time
	UpdatedAt              time.Time
}

type OrderBookModel struct {
	ID              string `gorm:"primaryKey;type:uuid;default:gen_random_uuid()"`
	MarketTicker    string `gorm:"uniqueIndex"`
	OutcomeName     string
	LastUpdatedAt   time.Time
	SourceTimestamp time.Time
	Bids            PriceLevels `gorm:"type:jsonb"`
	Asks            PriceLevels `gorm:"type:jsonb"`
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type BestBidAskUpdateModel struct {
	ID           string             `gorm:"primaryKey;type:uuid;default:gen_random_uuid()"`
	MarketTicker string             `gorm:"index:idx_bba_market_outcome"`
	OutcomeName  string             `gorm:"index:idx_bba_market_outcome"`
	BestBid         *domain.PriceLevel `gorm:"serializer:json"`
	BestAsk         *domain.PriceLevel `gorm:"serializer:json"`
	ChangedAt       time.Time          `gorm:"index"`
	SourceTimestamp time.Time
	CreatedAt       time.Time
}

// ListeningMarketModel persists markets the plugin auto-subscribes to for both
// order book and best bid/ask updates on startup.
type ListeningMarketModel struct {
	ID           string `gorm:"primaryKey;type:uuid;default:gen_random_uuid()"`
	MarketTicker string `gorm:"uniqueIndex:idx_listening_market"`
	OutcomeName  string `gorm:"uniqueIndex:idx_listening_market"`
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

func (ListeningMarketModel) TableName() string { return "listening_markets" }

type SyncStateModel struct {
	ID              string `gorm:"primaryKey;type:uuid;default:gen_random_uuid()"`
	Source          string `gorm:"uniqueIndex:idx_sync_source_type"`
	SyncType        string `gorm:"uniqueIndex:idx_sync_source_type"`
	Status          string `gorm:"index"`
	LastStartedAt   *time.Time
	LastCompletedAt *time.Time
	LastError       string
	Cursor          string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}
