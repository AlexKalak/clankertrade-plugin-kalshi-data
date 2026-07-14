# Plugin Architecture

The main architecture is:

```text
controller -> service -> repository
```

Controllers may be gRPC or HTTP controllers.

## Dependency Direction

- Controllers handle transport concerns only.
- Controllers call services.
- Services contain business logic and orchestration.
- Services call repositories for persistence.
- Repositories contain database access logic.
- Controllers must not access repositories directly.
- Repositories must not call services or controllers.
- Kalshi external API logic should stay inside Kaslhi API services, not controllers or repositories.

## Storage

- Persistent storage uses PostgreSQL.
- The plugin owns its own database.
- Storage is accessed through repositories.
- Repository implementations usually use GORM.
- Database schema changes should be handled through migrations or an explicit GORM auto-migration setup, depending on project convention.
- Other plugins must not access this plugin database directly.

## Plugin Models

- Plugin models should be Go structs representing the models described in `DATA_MODEL.md`.
- Go structs should use useful Go types instead of raw string-like placeholder types.
- Use `time.Time` for timestamps.
- Use decimal-safe types for prices and sizes. Do not use binary floating point types for persisted price/size values.

## Services

- Services should have their own packages.
- Service packages should export interfaces rather than concrete structs where useful.
- Services should expose clear domain-level behavior and should not leak transport, storage, or external API implementation details.

### Kaslhi API Service

Responsibilities:

- Provide access to Kalshi HTTP endpoints.
- Accept credentials and settings through an exported configuration struct.
- Convert external Kalshi entities to plugin domain models, for example event and market models.
- Compose the internal Kaslhi WebSocket service for streaming functionality.
- Fetch market data before subscribing to WebSocket updates for that market.

### Internal Kalshi WebSocket Service

Responsibilities:

- Subscribe to Kalshi order book updates by market ticker.
- Reuse the same WebSocket connection where possible.
- Reconnect when the WebSocket connection is disrupted.
- Restore previous subscriptions after reconnect.
- Log connection failures and reconnect attempts.
- Stop long-running goroutines when the provided context is cancelled.

### OrderBookUpdatesStorageService

Responsibilities:

- Subscribe to order book updates from the Kalshi API Service.
- Store the latest known order book in the database.
- Do not store historical order book snapshots unless explicitly required by a future spec.
- Upsert order books by market ticker.

### BestBidAskUpdatesService

Responsibilities:

- Subscribe to order book updates from the Kalshi API Service.
- Detect best bid or best ask changes for each token.
- Store a new `BestBidAskUpdate` only when best bid or best ask changes compared to the last known value for the token.
- Store best bid/ask updates historically.
- Provide subscription logic to stream best bid/ask updates to subscribers.

### ListeningMarketsService

Responsibilities:

- Persist markets that should be auto-subscribed in the single `listening_markets` table.
- On startup, load all persisted listening markets and subscribe to both their order book and best bid/ask streams using the server-lifetime context.
- Expose an `Add` operation that persists a market and immediately subscribes to both its streams.
- Expose a `Remove` operation that deletes a market and cancels its live subscriptions. Each market's subscriptions run under a dedicated cancellable context so they can be stopped individually.
- Subscriptions reuse the existing OrderBook and BestBidAsk services, so WebSocket tracking and persistence are driven by the same code paths as on-demand subscribers.

## Controllers

### gRPC Controllers

gRPC is the primary API.

Required functions:

- `GetOrderBook(marketTicker, outcome)`
  - Returns the latest order book for the requested market condition and outcome.
  - `outcome` should be `YES` or `NO`.

- `SubscribeToOrderBook(marketTciker, outcome)`
  - Streams order book updates for the requested market condition and outcome.
  - `outcome` should be `YES` or `NO`.

- `SubscribeToBestBidAskUpdates(marketTicker, outcome)`
  - Streams best bid/ask updates for the requested market condition and outcome.
  - `outcome` should be `YES` or `NO`.
### HTTP Controllers

HTTP controllers should expose equivalent read-only endpoints where useful.

HTTP endpoints should not expose direct database access. They should call the same services as gRPC controllers.

The HTTP controller exposes an event lookup endpoint backed by the Kalshi API Service:

- `GET /events?ticker=...`
  - Returns a single event resolved by event ticker, served from the local database when available and otherwise fetched from Kalshi and persisted.

The HTTP controller also exposes a single write endpoint for registering listening markets:

- `POST /listening-markets`
  - Registers a market for auto-subscription, persisting it to the `listening_markets` table and subscribing to both its order book and best bid/ask streams immediately.
  - Body identifies the market by `{"marketTicker": "...", "outcome": "YES|NO"}`.

- `DELETE /listening-markets?marketTicker=...&outcome=YES|NO`
  - Unregisters a listening market, deleting it from the `listening_markets` table and cancelling its live subscriptions. Responds with `204 No Content`.

- `GET /listening-markets?ticker=...`
  - Returns an array of a single market's outcomes (by market ticker), each annotated with `listening` indicating whether it is registered as a listening market.

- `GET /listening-markets/for-event?ticker=...`
  - Resolves the event by event ticker (via the Kalshi API Service) and returns an array of every market outcome of the event, each annotated with `listening`.

  In both cases the listening checks for all outcomes are resolved in a single database query.
