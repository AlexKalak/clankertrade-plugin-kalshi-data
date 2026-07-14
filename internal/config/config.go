package config

import (
	"fmt"
	"os"
)

type Config struct {
	Database DatabaseConfig
	GRPC     ServerConfig
	HTTP     ServerConfig
	Kalshi   KalshiConfig
	LogLevel string
}

type DatabaseConfig struct{ DSN string }

type ServerConfig struct {
	Address string
	Enabled bool
}

// KalshiConfig holds the Kalshi HTTP/WebSocket endpoints and optional API
// credentials. Credentials are only required for authenticated endpoints; when
// empty, requests are sent unauthenticated.
type KalshiConfig struct {
	HTTPBaseURL string
	WSURL       string
	APIKeyID    string
	// PrivateKey is the path to a PEM-encoded RSA private key file used to sign
	// authenticated Kalshi requests. Empty means requests are unauthenticated.
	PrivateKeyPath string
}

func Load() Config {
	return Config{
		Database: DatabaseConfig{DSN: env("DATABASE_DSN", "")},
		GRPC:     ServerConfig{Address: env("GRPC_ADDRESS", ":9091"), Enabled: true},
		HTTP:     ServerConfig{Address: env("HTTP_ADDRESS", ":8081"), Enabled: env("HTTP_ENABLED", "false") == "true"},
		Kalshi: KalshiConfig{
			HTTPBaseURL:    env("KALSHI_HTTP_BASE_URL", "https://api.elections.kalshi.com/trade-api/v2"),
			WSURL:          env("KALSHI_WS_URL", "wss://api.elections.kalshi.com/trade-api/ws/v2"),
			APIKeyID:       env("KALSHI_API_KEY_ID", ""),
			PrivateKeyPath: env("KALSHI_PRIVATE_KEY_PATH", ""),
		},
		LogLevel: env("LOG_LEVEL", "info"),
	}
}

func (c Config) Validate() error {
	if c.Database.DSN == "" {
		return fmt.Errorf("DATABASE_DSN is required")
	}
	if c.GRPC.Address == "" {
		return fmt.Errorf("GRPC_ADDRESS is required")
	}
	if c.Kalshi.HTTPBaseURL == "" {
		return fmt.Errorf("KALSHI_HTTP_BASE_URL is required")
	}
	if c.Kalshi.WSURL == "" {
		return fmt.Errorf("KALSHI_WS_URL is required")
	}
	return nil
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
