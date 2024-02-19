package ingestion

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// KafkaConfig holds configuration for the Kafka ingestor.
type KafkaConfig struct {
	Brokers       string
	Topic         string
	GroupID       string
	AutoOffsetReset string
}

// KafkaIngestor implements the Ingestor interface for Kafka.
type KafkaIngestor struct {
	name     string
	config   KafkaConfig
	consumer *kafka.Consumer
	errChan  chan error

	// Internal context for managing the goroutine lifecycle independently of the external Run context.
	kCtx    context.Context
	kCancel context.CancelFunc
}

// NewKafkaIngestor creates a new KafkaIngestor.
func NewKafkaIngestor(name string, cfg KafkaConfig) (*KafkaIngestor, error) {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": cfg.Brokers,
		"group.id":          cfg.GroupID,
		"auto.offset.reset": cfg.AutoOffsetReset,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka consumer: %w", err)
	}

	k := &KafkaIngestor{
		name:     name,
		config:   cfg,
		consumer: consumer,
		errChan:  make(chan error, 1),
	}
	k.kCtx, k.kCancel = context.WithCancel(context.Background()) // Initialize internal context

	return k, nil
}

// Run starts the Kafka ingestion process. It consumes messages from Kafka
// and sends them to the provided msgChan.
func (k *KafkaIngestor) Run(ctx context.Context, msgChan chan<- Message) error {
	log.Printf("Starting Kafka ingestor '%s' for topic '%s' on brokers '%s'...", k.name, k.config.Topic, k.config.Brokers)

	err := k.consumer.SubscribeTopics([]string{k.config.Topic}, nil)
	if err != nil {
		return fmt.Errorf("failed to subscribe to Kafka topic '%s': %w", k.config.Topic, err)
	}

	go func() {
		defer k.consumer.Close() // Ensure consumer is closed when goroutine exits
		defer close(k.errChan)

		for {
			select {
			case <-ctx.Done(): // External context cancellation (e.g., application shutdown)
				log.Printf("Kafka ingestor '%s' received external shutdown signal.", k.name)
				return
			case <-k.kCtx.Done(): // Internal context cancellation (e.g., k.Stop() called)
				log.Printf("Kafka ingestor '%s' received internal shutdown signal.", k.name)
				return
			default:
				ev := k.consumer.Poll(100) // Poll for events with a timeout
				if ev == nil {
					continue
				}

				switch e := ev.(type) {
				case *kafka.Message:
					msg := Message{
						ID:        fmt.Sprintf("%s-%d-%d", k.config.Topic, e.TopicPartition.Partition, e.TopicPartition.Offset),
						Payload:   e.Value,
						Timestamp: e.Timestamp.UnixMilli(),
						Metadata: map[string]interface{}{
							"topic":     *e.TopicPartition.Topic,
							"partition": e.TopicPartition.Partition,
							"offset":    e.TopicPartition.Offset,
							"key":       string(e.Key),
							"headers":   e.Headers,
						},
					}
					select {
					case msgChan <- msg:
						// Message sent successfully
					case <-ctx.Done():
						log.Printf("Kafka ingestor '%s': external context cancelled while sending message.", k.name)
						return
					case <-k.kCtx.Done():
						log.Printf("Kafka ingestor '%s': internal context cancelled while sending message.", k.name)
						return
					case <-time.After(5 * time.Second): // Prevent blocking indefinitely if msgChan is full
						log.Printf("Kafka ingestor '%s': timed out sending message, msgChan full or blocked?", k.name)
					}
				case kafka.Error:
					if e.IsFatal() {
						log.Printf("Kafka ingestor '%s' encountered fatal error: %v", k.name, e)
						k.errChan <- fmt.Errorf("kafka fatal error: %w", e)
						return
					}
					// Non-fatal errors are logged
					log.Printf("Kafka ingestor '%s' error: %v (IsBrokerRecovery: %v)", k.name, e, e.IsBrokerRecovery())
				default:
					// Event ignored (e.g., stats, assignments)
				}
			}
		}
	}()

	// Block until an error occurs or the errChan is closed by the goroutine
	return <-k.errChan
}

// Stop gracefully shuts down the Kafka ingestor.
func (k *KafkaIngestor) Stop() error {
	log.Printf("Stopping Kafka ingestor '%s'...", k.name)
	k.kCancel() // Signal the internal goroutine to stop
	// The consumer.Close() is handled by the goroutine upon exit.
	return nil
}

// Name returns the name of the Kafka ingestor.
func (k *KafkaIngestor) Name() string {
	return k.name
}
