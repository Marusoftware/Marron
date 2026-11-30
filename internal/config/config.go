package config

import (
	"fmt"
	"log/slog"
	"os"
	"time"
)

type Config struct {
	ListenAddr      string
	DatabaseURL     string
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
}

func Load() (Config, error) {
	cfg := Config{
		ListenAddr:      value("MARRON_LISTEN_ADDR", ":8080"),
		DatabaseURL:     os.Getenv("MARRON_DATABASE_URL"),
		ShutdownTimeout: 10 * time.Second,
		LogLevel:        slog.LevelInfo,
	}
	if cfg.DatabaseURL == "" {
		return Config{}, fmt.Errorf("MARRON_DATABASE_URL is required")
	}
	if raw := os.Getenv("MARRON_SHUTDOWN_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("MARRON_SHUTDOWN_TIMEOUT must be a positive duration")
		}
		cfg.ShutdownTimeout = d
	}
	if raw := os.Getenv("MARRON_LOG_LEVEL"); raw != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(raw)); err != nil {
			return Config{}, fmt.Errorf("MARRON_LOG_LEVEL: %w", err)
		}
	}
	return cfg, nil
}

func value(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
