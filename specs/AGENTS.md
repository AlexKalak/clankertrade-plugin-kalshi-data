# Plugin Rules

This plugin collects, stores, and exposes Kalshi data.

The plugin is responsible only for data handling and data access. It must not execute trades, manage wallets, manage private keys, or make trading decisions.

## Responsibilities

- Fetch Kalshi markets and events.
- Subscribe to Kalshi WebSocket order book updates.
- Store data received from Kalashi in the plugin database.
- Store the latest order book state per market ticker and outcome.
- Store best bid/ask updates historically when values change.
- Expose collected data through gRPC and HTTP APIs.

## Non-responsibilities

- Do not execute trades.
- Do not manage wallets or private keys.
- Do not make trading decisions.
- Do not expose direct database access to other plugins.
- Do not depend on another plugin's internal implementation details.

## Tech Stack

- Go
- PostgreSQL
- GORM
- gRPC
- HTTP

## Configuration Rules

- All external URLs, credentials, database settings, and server ports must be provided through configuration.
- No credentials, secrets, endpoint URLs, or ports should be hardcoded.
- Configuration should be represented with explicit Go config structs where useful.

## Related Specifications

- `ARCHITECTURE.md` describes service, repository, controller, and storage architecture.
- `DATA_MODEL.md` describes domain/storage models and indexing guidance.
