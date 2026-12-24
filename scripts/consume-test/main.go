package main

import (
	"fmt"
	"log"
	"os"

	logira "github.com/logirasdk/logira-sdk-go"
)

func main() {
	apiKey := os.Getenv("LOGIRA_API_KEY")
	if apiKey == "" {
		log.Fatal("LOGIRA_API_KEY environment variable is required")
	}

	services := []string{
		"api-gateway",
		"auth-service",
		"billing-service",
		"notification-service",
	}

	levels := []logira.LogLevel{
		logira.LevelInfo,
		logira.LevelWarn,
		logira.LevelError,
		logira.LevelDebug,
	}

	total := 0

	for _, service := range services {
		logger, err := logira.New(logira.Config{
			APIKey:      apiKey,
			Service:     service,
			Environment: "sandbox",
		})
		if err != nil {
			log.Fatalf("failed to create logger for service %q: %v", service, err)
		}

		fmt.Printf("Sending 20 logs for service %q...\n", service)

		for i := 0; i < 20; i++ {
			level := levels[i%len(levels)]
			message := fmt.Sprintf("[%s] test log entry %d", service, i+1)
			metadata := map[string]any{
				"index":   i + 1,
				"service": service,
			}

			switch level {
			case logira.LevelInfo:
				logger.Info(message, metadata)
			case logira.LevelWarn:
				logger.Warn(message, metadata)
			case logira.LevelError:
				logger.Error(message, metadata)
			case logira.LevelDebug:
				logger.Debug(message, metadata)
			}

			total++
		}

		logger.Shutdown()
		fmt.Printf("  done (%d logs sent so far)\n", total)
	}

	fmt.Printf("\nFinished: %d logs sent across %d services.\n", total, len(services))
}
