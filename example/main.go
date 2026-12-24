package main

import (
	"log"

	logira "github.com/logirasdk/logira-sdk-go"
)

func main() {
	logger, err := logira.New(logira.Config{
		APIKey:  "lgr_live_your_api_key_here",
		Service: "my-service",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer logger.Shutdown()

	logger.Info("Application started", map[string]any{"version": "1.0.0"})
	logger.Warn("Configuration value missing, using default", map[string]any{"key": "CACHE_TTL", "default": 300})
	logger.Error("Failed to connect to upstream", map[string]any{"host": "payments.example.com", "timeout_ms": 5000})
	logger.Debug("Request processed", map[string]any{"path": "/api/orders", "duration_ms": 12.4})
}
