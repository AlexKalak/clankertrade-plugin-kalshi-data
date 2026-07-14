# Data Model

This document describes the Kalshi Data Plugin domain models.

Use these models as domain/storage guidance. Go implementations should use appropriate Go types, for example `time.Time` for timestamps and decimal-safe numeric types for prices and sizes.

## Modeling Rules

- Preserve stable external Kaslhi identifiers on all imported entities.
- Internal database IDs may be used, but they must not replace external IDs.
- Prefer normalized domain models over raw Kalshi API response models.
- Raw Kalshi responses may be stored separately for debugging or auditing only if needed.
- Prices and sizes must not be stored as binary floating point values if precision matters.
- Use decimal strings, fixed-point integers, or decimal-safe types for price and size values.
- Timestamps should be stored as timezone-aware timestamps.
- Order books are primarily keyed by `marketTicker` and store yes outcome orderbook, because orderbook for no outcome is just reversed orderbook yes outcome.

## Entity Relationships

- One `Event` can contain many `Market` records.
- One `Market` belongs to zero or one `Event`.
- Market ticker can have one current `OrderBook`.
- Market ticker can have many `BestBidAskUpdate` records.

## Event

Represents a Kalshi event that groups one or more related markets.

Fields:
- `event_ticker`: external Kalshi event identifier,
- `series_ticker`: series ticker,
- `sub_title`: subtitile,
- `title`: title,
- `category`: category,
- `fee_type_override`: string,
- `fee_multiplier_override`: number,

Recommended constraints/indexes:

- `event_ticker` should be unique and indexed.
- `series_ticker` should be indexed.
- `category` should be indexed.

## Market

Represents a specific Kalshi prediction question. Binary markets usually have YES and NO outcome tokens.

Fields:

- `id`: internal database identifier
- `ticker`: external Kalshi market identifier
- `event_ticker`: event ticker needed to wire with event
- `yes_sub_title`: subtitile for yes outcome
- `no_sub_title`: subtitile for nooutcome
- `open_time`: time when market opened
- `close_time`: time when market closed
- `latest_expiration_time`: latest expiration time
- `settlement_timer_seconds`: settelment timer in seconds,
- `rules_primary`: primary rules of market
- `rules_secondary`: secondary rules of market
- `title`: market title,
- `subtitle`: subtitle,
- `early_close_condition`: early close condition,

Recommended constraints/indexes:

- `ticker` should be unique and indexed.
- `eventTicker` should be indexed.
## PriceLevel

Represents one order book price level.

Fields:

- `price`: price level as a decimal-safe value.
- `size`: available size at this price level as a decimal-safe value.

Implementation notes:

- `price` and `size` should use decimal-safe storage.
- Do not use binary floating point types for persisted values.

## OrderBook

Represents the current order book for a specific outcome token.

The plugin should store the latest known order book per `tokenId`. Historical order book snapshots should only be stored if explicitly required by a future spec.

Fields:

- `id`: internal database identifier.
- `marketTicker`: Kalshi market identifier.
- `outcome`: outcome.
- `lastUpdatedAt`: timestamp of the latest external order book update.
- `bids`: ordered list of bid `PriceLevel` values.
- `asks`: ordered list of ask `PriceLevel` values.
- `createdAt`: internal record creation timestamp.
- `updatedAt`: internal record update timestamp.

Recommended constraints/indexes:

- `marketTicker` and `outcome` should be unique.

## BestBidAskUpdate

Represents a stored update emitted only when the best bid or best ask changes for a token.

Fields:

- `id`: internal database identifier.
- `marketTicker`: Kalshi market identifier.
- `outcome`: outcome.
- `bestBid`: best bid `PriceLevel`, if available.
- `bestAsk`: best ask `PriceLevel`, if available.
- `changedAt`: timestamp when the best bid/ask changed.
- `createdAt`: internal record creation timestamp.

Recommended constraints/indexes:

- `marketTicker` and `outcome` should be unique.


## ListeningMarket

Represents a market the plugin automatically subscribes to on startup. Listening
markets are persisted in a single `listening_markets` table and drive both order
book and best bid/ask subscriptions, so the subscription set is restored and
re-subscribed on every restart.

Fields:

- `id`: internal database identifier.
- `marketTicker`: Kalshi market identifier.
- `outcome`: outcome (`YES` or `NO`).
- `createdAt`: internal record creation timestamp.
- `updatedAt`: internal record update timestamp.

Recommended constraints/indexes:

- The combination `marketTicker + outcome` should be unique so duplicate registrations are idempotent.

## API Model Notes

Public API models do not have to expose every internal field.

- gRPC/HTTP responses should expose stable external identifiers such as `marketTicker` and `outcome`.
- Internal database IDs should only be exposed if needed.
- Condition-level order book APIs must clearly specify which outcome is returned, for example YES, NO, or all outcomes.
