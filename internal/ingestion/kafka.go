package ingestion

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/segmentio/kafka-go"
)

// KafkaConfig holds the configuration for the Kafka ingester.
type KafkaConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

// KafkaIngester is responsible for consuming messages from Kafka.
type KafkaIngester struct {
	config    KafkaConfig
	reader    *kafka.Reader
	messages  chan []byte // Channel to send consumed messages to
	errChan   chan error  // Channel to send errors to
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	isRunning bool
	mu        sync.Mutex
}

// NewKafkaIngester creates a new KafkaIngester instance.
// It initializes the Kafka reader but does not start consumption.
func NewKafkaIngester(cfg KafkaConfig) (*KafkaIngester, error) {
	if len(cfg.Brokers) == 0 || cfg.Topic == "" || cfg.GroupID == "" {
		return nil, fmt.Errorf("Kafka configuration requires brokers, topic, and group ID")
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  cfg.Brokers,
		Topic:    cfg.Topic,
		GroupID:  cfg.GroupID,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})

	ctx, cancel := context.WithCancel(context.Background())

	return &KafkaIngester{
		config:    cfg,
		reader:    r,
		messages:  make(chan []byte),
		errChan:   make(chan error, 1), // Buffered to prevent blocking on error send
		ctx:       ctx,
		cancel:    cancel,
		isRunning: false,
	}, nil
}

// Start begins consuming messages from Kafka in a goroutine.
// It returns a channel where consumed messages will be sent and an error channel.
// The consumer will stop when the ingester's context is cancelled or Stop is called.
func (ki *KafkaIngester) Start() (<-chan []byte, <-chan error) {
	ki.mu.Lock()
	if ki.isRunning {
		ki.mu.Unlock()
		return ki.messages, ki.errChan // Already running
	}
	ki.isRunning = true
	ki.wg.Add(1)
	ki.mu.Unlock()

	log.Printf("Starting Kafka ingester for topic: %s, group: %s", ki.config.Topic, ki.config.GroupID)

	go func() {
		defer ki.wg.Done()
		defer close(ki.messages)
		defer close(ki.errChan)
		defer func() {
			if err := ki.reader.Close(); err != nil {
				log.Printf("Error closing Kafka reader: %v", err)
				select {
				case ki.errChan <- fmt.Errorf("error closing Kafka reader: %w", err):
				default:
					// Non-blocking send in case channel is not read
				}
			}
			log.Printf("Kafka ingester for topic %s stopped.", ki.config.Topic)
		}()

		for {
			select {
			case <-ki.ctx.Done():
				log.Printf("Kafka ingester context done for topic %s, shutting down.", ki.config.Topic)
				return
			default:
				m, err := ki.reader.ReadMessage(ki.ctx)
				if err != nil {
					// kafka.ErrClosed means reader was closed gracefully
					if err == context.Canceled || err == context.DeadlineExceeded || err.Error() == "kafka: reader closed" {
						log.Printf("Kafka reader for topic %s closed or context cancelled.", ki.config.Topic)
						return
					}
					log.Printf("Error reading message from Kafka for topic %s: %v", ki.config.Topic, err)
					select {
					case ki.errChan <- fmt.Errorf("failed to read Kafka message: %w", err):
					default:
						// Non-blocking send
					}
					// Depending on error, might need to sleep or retry
					continue
				}

				select {
				case ki.messages <- m.Value:
					// Message sent successfully
					// log.Printf("Consumed message from topic %s, partition %d, offset %d", m.Topic, m.Partition, m.Offset)
				case <-ki.ctx.Done():
					log.Printf("Kafka ingester context done while sending message for topic %s.", ki.config.Topic)
					return
				default:
					// This case handles if messages channel is full.
					// For a real-time system, dropping messages might be acceptable
					// or we might need a more robust backpressure mechanism.
					log.Printf("Warning: Messages channel full for topic %s, dropping message from partition %d, offset %d", m.Topic, m.Partition, m.Offset)
					select {
					case ki.errChan <- fmt.Errorf("message channel full, dropped message from topic %s, partition %d, offset %d", m.Topic, m.Partition, m.Offset):
					default:
					}
				}
			}
		}
	}()

	return ki.messages, ki.errChan
}

// Stop gracefully shuts down the Kafka ingester.
func (ki *KafkaIngester) Stop() {
	ki.mu.Lock()
	if !ki.isRunning {
		ki.mu.Unlock()
		return // Not running
	}
	ki.isRunning = false
	ki.mu.Unlock()

	log.Printf("Stopping Kafka ingester for topic: %s...", ki.config.Topic)
	ki.cancel()        // Signal the goroutine to stop
	ki.wg.Wait()       // Wait for the goroutine to finish
	log.Printf("Kafka ingester for topic %s stopped successfully.", ki.config.Topic)
}