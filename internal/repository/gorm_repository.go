package repository

import (
	"context"
	"errors"

	"github.com/clankertrade/kalshi-data-plugin/internal/domain"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type GormRepositories struct {
	Events     EventRepository
	Markets    MarketRepository
	OrderBooks OrderBookRepository
	BestBidAsk BestBidAskRepository
	Listening  ListeningMarketRepository
	SyncStates SyncStateRepository
}

func NewGormRepositories(db *gorm.DB) GormRepositories {
	return GormRepositories{
		Events:     &gormEventRepository{db},
		Markets:    &gormMarketRepository{db},
		OrderBooks: &gormOrderBookRepository{db},
		BestBidAsk: &gormBestBidAskRepository{db},
		Listening:  &gormListeningMarketRepository{db},
		SyncStates: &gormSyncStateRepository{db},
	}
}

func AutoMigrate(db *gorm.DB) error {
	return db.AutoMigrate(&EventModel{}, &MarketModel{}, &OrderBookModel{}, &BestBidAskUpdateModel{}, &ListeningMarketModel{}, &SyncStateModel{})
}

type gormEventRepository struct{ db *gorm.DB }

func (r *gormEventRepository) Upsert(ctx context.Context, e *domain.Event) error {
	m := eventToModel(*e)
	if err := r.db.WithContext(ctx).Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "event_ticker"}}, UpdateAll: true}).Create(&m).Error; err != nil {
		return err
	}
	e.ID = m.ID
	e.CreatedAt = m.CreatedAt
	e.UpdatedAt = m.UpdatedAt
	return nil
}

func (r *gormEventRepository) FindByTicker(ctx context.Context, eventTicker string) (domain.Event, error) {
	var m EventModel
	err := r.db.WithContext(ctx).Preload("Markets").Where("event_ticker = ?", eventTicker).First(&m).Error
	return modelToEvent(m), mapErr(err)
}

type gormMarketRepository struct{ db *gorm.DB }

func (r *gormMarketRepository) Upsert(ctx context.Context, mkt *domain.Market) error {
	m := marketToModel(*mkt)
	if err := r.db.WithContext(ctx).Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "ticker"}}, UpdateAll: true}).Create(&m).Error; err != nil {
		return err
	}
	mkt.ID = m.ID
	mkt.CreatedAt = m.CreatedAt
	mkt.UpdatedAt = m.UpdatedAt
	return nil
}

func (r *gormMarketRepository) FindByTicker(ctx context.Context, ticker string) (domain.Market, error) {
	var m MarketModel
	err := r.db.WithContext(ctx).Where("ticker = ?", ticker).First(&m).Error
	return modelToMarket(m), mapErr(err)
}
func (r *gormMarketRepository) ListByTickers(ctx context.Context, tickers []string) ([]domain.Market, error) {
	if len(tickers) == 0 {
		return nil, nil
	}
	var models []MarketModel
	if err := r.db.WithContext(ctx).Where("ticker IN ?", tickers).Order("event_ticker").Find(&models).Error; err != nil {
		return nil, err
	}
	markets := make([]domain.Market, 0, len(models))
	for _, m := range models {
		markets = append(markets, modelToMarket(m))
	}
	return markets, nil
}

type gormOrderBookRepository struct{ db *gorm.DB }

func (r *gormOrderBookRepository) UpsertByMarketTicker(ctx context.Context, ob *domain.OrderBook) error {
	m := orderBookToModel(*ob)
	if err := r.db.WithContext(ctx).Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "market_ticker"}}, UpdateAll: true}).Create(&m).Error; err != nil {
		return err
	}
	ob.ID = m.ID
	ob.CreatedAt = m.CreatedAt
	ob.UpdatedAt = m.UpdatedAt
	return nil
}

func (r *gormOrderBookRepository) FindByMarketTicker(ctx context.Context, marketTicker string) (domain.OrderBook, error) {
	var m OrderBookModel
	err := r.db.WithContext(ctx).Where("market_ticker = ?", marketTicker).First(&m).Error
	return modelToOrderBook(m), mapErr(err)
}

type gormBestBidAskRepository struct{ db *gorm.DB }

func (r *gormBestBidAskRepository) Insert(ctx context.Context, u *domain.BestBidAskUpdate) error {
	m := bestBidAskToModel(*u)
	if err := r.db.WithContext(ctx).Create(&m).Error; err != nil {
		return err
	}
	u.ID = m.ID
	u.CreatedAt = m.CreatedAt
	return nil
}

func (r *gormBestBidAskRepository) LatestByMarket(ctx context.Context, marketTicker string, outcome domain.Outcome) (domain.BestBidAskUpdate, error) {
	var m BestBidAskUpdateModel
	err := r.db.WithContext(ctx).Where("market_ticker = ? AND outcome_name = ?", marketTicker, string(outcome)).Order("changed_at DESC").First(&m).Error
	return modelToBestBidAsk(m), mapErr(err)
}

func (r *gormBestBidAskRepository) ListByMarket(ctx context.Context, marketTicker string, outcome domain.Outcome, limit int) ([]domain.BestBidAskUpdate, error) {
	q := r.db.WithContext(ctx).Where("market_ticker = ? AND outcome_name = ?", marketTicker, string(outcome)).Order("changed_at DESC")
	if limit > 0 {
		q = q.Limit(limit)
	}
	var models []BestBidAskUpdateModel
	if err := q.Find(&models).Error; err != nil {
		return nil, err
	}
	updates := make([]domain.BestBidAskUpdate, 0, len(models))
	for _, m := range models {
		updates = append(updates, modelToBestBidAsk(m))
	}
	return updates, nil
}

type gormListeningMarketRepository struct{ db *gorm.DB }

func (r *gormListeningMarketRepository) Add(ctx context.Context, m *domain.ListeningMarket) error {
	model := ListeningMarketModel{MarketTicker: m.MarketTicker, OutcomeName: string(m.Outcome)}
	if err := r.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&model).Error; err != nil {
		return err
	}
	m.ID = model.ID
	return nil
}

func (r *gormListeningMarketRepository) Remove(ctx context.Context, m domain.ListeningMarket) error {
	return r.db.WithContext(ctx).Where("market_ticker = ? AND outcome_name = ?", m.MarketTicker, string(m.Outcome)).Delete(&ListeningMarketModel{}).Error
}

func (r *gormListeningMarketRepository) List(ctx context.Context) ([]domain.ListeningMarket, error) {
	var models []ListeningMarketModel
	if err := r.db.WithContext(ctx).Find(&models).Error; err != nil {
		return nil, err
	}
	markets := make([]domain.ListeningMarket, 0, len(models))
	for _, m := range models {
		markets = append(markets, domain.ListeningMarket{ID: m.ID, MarketTicker: m.MarketTicker, Outcome: domain.Outcome(m.OutcomeName), CreatedAt: m.CreatedAt, UpdatedAt: m.UpdatedAt})
	}
	return markets, nil
}

func (r *gormListeningMarketRepository) ExistingListeningMarkets(ctx context.Context, candidates []domain.ListeningMarket) ([]domain.ListeningMarket, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	tickers := make([]string, 0, len(candidates))
	for _, c := range candidates {
		tickers = append(tickers, c.MarketTicker)
	}

	var models []ListeningMarketModel
	if err := r.db.WithContext(ctx).Where("market_ticker IN ?", tickers).Find(&models).Error; err != nil {
		return nil, err
	}

	existing := make([]domain.ListeningMarket, 0, len(candidates))
	for _, c := range candidates {
		for _, m := range models {
			if m.MarketTicker == c.MarketTicker && m.OutcomeName == string(c.Outcome) {
				existing = append(existing, c)
				break
			}
		}
	}
	return existing, nil
}

type gormSyncStateRepository struct{ db *gorm.DB }

func (r *gormSyncStateRepository) Upsert(ctx context.Context, s *domain.SyncState) error {
	m := syncStateToModel(*s)
	if err := r.db.WithContext(ctx).Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "source"}, {Name: "sync_type"}}, UpdateAll: true}).Create(&m).Error; err != nil {
		return err
	}
	s.ID = m.ID
	s.CreatedAt = m.CreatedAt
	s.UpdatedAt = m.UpdatedAt
	return nil
}

func mapErr(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ErrNotFound
	}
	return err
}

func modelToEvent(m EventModel) domain.Event {
	event := domain.Event{
		ID:                    m.ID,
		EventTicker:           m.EventTicker,
		SeriesTicker:          m.SeriesTicker,
		SubTitle:              m.SubTitle,
		Title:                 m.Title,
		Category:              m.Category,
		FeeTypeOverride:       m.FeeTypeOverride,
		FeeMultiplierOverride: domain.Decimal(m.FeeMultiplierOverride),
		CreatedAt:             m.CreatedAt,
		UpdatedAt:             m.UpdatedAt,
	}
	for _, mkt := range m.Markets {
		event.Markets = append(event.Markets, modelToMarket(mkt))
	}
	return event
}

func eventToModel(e domain.Event) EventModel {
	return EventModel{
		ID:                    e.ID,
		EventTicker:           e.EventTicker,
		SeriesTicker:          e.SeriesTicker,
		SubTitle:              e.SubTitle,
		Title:                 e.Title,
		Category:              e.Category,
		FeeTypeOverride:       e.FeeTypeOverride,
		FeeMultiplierOverride: string(e.FeeMultiplierOverride),
	}
}

func marketToModel(m domain.Market) MarketModel {
	return MarketModel{
		ID:                     m.ID,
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
		OpenTime:               m.OpenTime,
		CloseTime:              m.CloseTime,
		LatestExpirationTime:   m.LatestExpirationTime,
	}
}

func modelToMarket(m MarketModel) domain.Market {
	return domain.Market{
		ID:                     m.ID,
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
		OpenTime:               m.OpenTime,
		CloseTime:              m.CloseTime,
		LatestExpirationTime:   m.LatestExpirationTime,
		CreatedAt:              m.CreatedAt,
		UpdatedAt:              m.UpdatedAt,
	}
}

func orderBookToModel(o domain.OrderBook) OrderBookModel {
	return OrderBookModel{
		ID:              o.ID,
		MarketTicker:    o.MarketTicker,
		OutcomeName:     string(o.OutcomeName),
		LastUpdatedAt:   o.LastUpdatedAt,
		SourceTimestamp: o.SourceTimestamp,
		Bids:            o.Bids,
		Asks:            o.Asks,
	}
}

func modelToOrderBook(m OrderBookModel) domain.OrderBook {
	return domain.OrderBook{
		ID:              m.ID,
		MarketTicker:    m.MarketTicker,
		OutcomeName:     domain.Outcome(m.OutcomeName),
		LastUpdatedAt:   m.LastUpdatedAt,
		SourceTimestamp: m.SourceTimestamp,
		Bids:            m.Bids,
		Asks:            m.Asks,
		CreatedAt:       m.CreatedAt,
		UpdatedAt:       m.UpdatedAt,
	}
}

func bestBidAskToModel(u domain.BestBidAskUpdate) BestBidAskUpdateModel {
	return BestBidAskUpdateModel{
		ID:              u.ID,
		MarketTicker:    u.MarketTicker,
		OutcomeName:     string(u.OutcomeName),
		BestBid:         u.BestBid,
		BestAsk:         u.BestAsk,
		ChangedAt:       u.ChangedAt,
		SourceTimestamp: u.SourceTimestamp,
	}
}

func modelToBestBidAsk(m BestBidAskUpdateModel) domain.BestBidAskUpdate {
	return domain.BestBidAskUpdate{
		ID:              m.ID,
		MarketTicker:    m.MarketTicker,
		OutcomeName:     domain.Outcome(m.OutcomeName),
		BestBid:         m.BestBid,
		BestAsk:         m.BestAsk,
		ChangedAt:       m.ChangedAt,
		SourceTimestamp: m.SourceTimestamp,
		CreatedAt:       m.CreatedAt,
	}
}

func syncStateToModel(s domain.SyncState) SyncStateModel {
	return SyncStateModel{
		ID:              s.ID,
		Source:          s.Source,
		SyncType:        s.SyncType,
		Status:          s.Status,
		LastStartedAt:   s.LastStartedAt,
		LastCompletedAt: s.LastCompletedAt,
		LastError:       s.LastError,
		Cursor:          s.Cursor,
	}
}
