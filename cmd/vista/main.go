package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"vista/internal/ingestion"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	fmt.Println("Starting Vista geospatial data processing framework...")

	// --- Kafka Ingester Setup ---
	kafkaBrokers := []string{"localhost:9092"} // Default Kafka broker
	kafkaTopic := "geospatial-data"
	kafkaGroupID := "vista-processor"

	kafkaCfg := ingestion.KafkaConfig{
		Brokers: kafkaBrokers,
		Topic:   kafkaTopic,
		GroupID: kafkaGroupID,
	}

	kafkaIngester, err := ingestion.NewKafkaIngester(kafkaCfg)
	if err != nil {
		log.Fatalf("Failed to create Kafka ingester: %v", err)
	}

	// Start Kafka ingester
	messages, errs := kafkaIngester.Start()

	// Handle messages and errors in separate goroutines
	go func() {
		for msg := range messages {
			fmt.Printf("Received Kafka message (len %d): %s\n", len(msg), string(msg))
			// TODO: Add actual processing pipeline here
		}
	}()

	go func() {
		for err := range errs {
			log.Printf("Kafka ingester error: %v", err)
		}
	}()

	// --- Graceful Shutdown ---
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	select {
	case s := <-sigChan:
		log.Printf("Received signal %s, shutting down...", s)
	case <-time.After(30 * time.Second): // Run for a limited time for testing, replace with actual app loop
		log.Println("Running for 30 seconds, then shutting down...")
	}

	// Stop ingesters gracefully
	log.Println("Stopping ingesters...")
	kafkaIngester.Stop()

	// Wait for a short period to allow goroutines to finish
	time.Sleep(1 * time.Second)

	fmt.Println("Vista application stopped.")
}
