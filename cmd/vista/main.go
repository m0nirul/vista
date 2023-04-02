package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"vista/internal/ingestion" // Import the new ingestion package
)

func main() {
	log.Println("Starting Vista geospatial framework...")

	// --- Configuration Placeholder ---
	// In a future commit, this will be loaded from a dedicated configuration file or service.
	// For now, it uses environment variables or sensible defaults for local development.
	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	kafkaTopic := os.Getenv("KAFKA_TOPIC")
	kafkaGroupID := os.Getenv("KAFKA_GROUP_ID")

	if kafkaBrokers == "" {
		kafkaBrokers = "localhost:9092" // Default Kafka broker address
	}
	if kafkaTopic == "" {
		kafkaTopic = "geospatial-data" // Default topic to consume from
	}
	if kafkaGroupID == "" {
		kafkaGroupID = "vista-consumer-group" // Default consumer group ID
	}
	// --- End Configuration Placeholder ---

	// Initialize the Kafka Ingestor using the new interface.
	kafkaCfg := ingestion.KafkaConfig{
		BootstrapServers: kafkaBrokers,
		GroupID:          kafkaGroupID,
		Topic:            kafkaTopic,
	}

	// Use the Ingestor interface type for more flexibility.
	var dataIngestor ingestion.Ingestor
	kafkaConsumer, err := ingestion.NewKafkaConsumer(kafkaCfg)
	if err != nil {
		log.Fatalf("Failed to create Kafka consumer: %v", err)
	}
	dataIngestor = kafkaConsumer

	// Create a context for the ingestor, allowing graceful shutdown.
	// This context will be cancelled when the main function exits or a signal is received.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // Ensure the context is cancelled to release resources.

	// Start the ingestor and retrieve its data channel.
	dataCh, err := dataIngestor.Start(ctx)
	if err != nil {
		log.Fatalf("Failed to start data ingestor (Source ID: %s): %v", dataIngestor.SourceID(), err)
	}
	log.Printf("Data ingestor (Source ID: %s) started, consuming from Kafka topic '%s'.", dataIngestor.SourceID(), kafkaTopic)

	// Goroutine to process incoming data points.
	// This acts as a rudimentary pipeline stage for demonstrating data flow.
	go func() {
		defer log.Println("Data processing goroutine stopped.")
		for {
			select {
			case dp, ok := <-dataCh:
				if !ok {
					log.Println("Ingestor data channel closed, stopping data processing.")
					return
				}
				// --- Placeholder for actual data processing and visualization pipeline ---
				// In a real scenario, this would involve:
				// 1. Geospatial indexing (e.g., pkg/geospatial/index.go)
				// 2. Real-time aggregation/analytics
				// 3. Pushing processed data to a WebSocket server for front-end clients
				log.Printf("Processed DataPoint (Source: %s, ID: %s, Timestamp: %d, Payload: %v)",
					dp.Source, dp.ID, dp.Timestamp, dp.Payload)
			case <-ctx.Done():
				log.Println("Main context cancelled, stopping data processing goroutine.")
				return
			}
		}
	}()

	// Set up OS signal handling for graceful shutdown.
	// We listen for SIGINT (Ctrl+C) and SIGTERM (kill command).
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Block until a shutdown signal is received.
	sig := <-sigChan
	log.Printf("Received signal %v, initiating graceful shutdown...", sig)

	// Stop the ingestor gracefully.
	if err := dataIngestor.Stop(); err != nil {
		log.Printf("Error stopping data ingestor (Source ID: %s): %v", dataIngestor.SourceID(), err)
	} else {
		log.Printf("Data ingestor (Source ID: %s) stopped.", dataIngestor.SourceID())
	}

	// Cancel the main context to signal all child goroutines (like the data processor) to stop.
	cancel()

	// Give a short grace period for all goroutines to finish their cleanup.
	time.Sleep(500 * time.Millisecond)

	log.Println("Vista shut down gracefully.")
}
