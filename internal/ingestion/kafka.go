package ingestion

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// KafkaConfig holds configuration parameters for the Kafka consumer.
type KafkaConfig struct {
	BootstrapServers string
	GroupID          string
	Topic            string
}

// KafkaConsumer implements the Ingestor interface for Kafka data sources.
// It manages the underlying Kafka client and channels for data flow and control.
type KafkaConsumer struct {
	consumer *kafka.Consumer
	config   KafkaConfig
	dataChan chan DataPoint
	quitChan chan struct{}
}

// NewKafkaConsumer creates a new KafkaConsumer instance based on the provided configuration.
// It initializes the Kafka client but does not start consumption yet.
func NewKafkaConsumer(cfg KafkaConfig) (*KafkaConsumer, error) {
	// Configure Kafka consumer with common settings.
	// `auto.offset.reset` to 'earliest' ensures consumption from the beginning if no offset is stored.
	// `enable.auto.commit` is set to false to allow manual, explicit offset committing for better control.
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  cfg.BootstrapServers,
		"group.id":           cfg.GroupID,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka consumer: %w", err)
	}

	return &KafkaConsumer{
		consumer: c,
		config:   cfg,
		dataChan: make(chan DataPoint), // Channel for sending processed data points
		quitChan: make(chan struct{}),  // Channel for signaling graceful shutdown
	}, nil
}

// Start initiates the Kafka consumer to begin receiving messages from the configured topic.
// It returns a read-only channel where ingested DataPoint objects will be sent.
// The provided context allows for external cancellation of the consumer goroutine.
func (kc *KafkaConsumer) Start(ctx context.Context) (<-chan DataPoint, error) {
	// Subscribe to the Kafka topic(s).
	err := kc.consumer.SubscribeTopics([]string{kc.config.Topic}, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to subscribe to topic %s: %w", kc.config.Topic, err)
	}

	// Start a goroutine to continuously consume messages.
	go kc.consumeMessages(ctx)

	return kc.dataChan, nil
}

// consumeMessages is the main loop for consuming Kafka messages.
// It polls for events, processes messages, and handles errors.
func (kc *KafkaConsumer) consumeMessages(ctx context.Context) {
	defer close(kc.dataChan) // Ensure the data channel is closed when the goroutine exits
	defer log.Printf("Kafka consumer for topic '%s' stopped.", kc.config.Topic)

	for {
		select {
		case <-ctx.Done():
			// Context was cancelled externally, indicating a graceful shutdown request.
			log.Printf("Kafka consumer for topic '%s' context cancelled, stopping.", kc.config.Topic)
			return
		case <-kc.quitChan:
			// Internal stop signal received from the Stop() method.
			log.Printf("Kafka consumer for topic '%s' stop signal received, stopping.", kc.config.Topic)
			return
		default:
			// Poll for events from Kafka with a timeout to allow checking context/quitChan.
			ev := kc.consumer.Poll(100) // 100ms timeout
			if ev == nil {
				continue // No event within the timeout, try again.
			}

			switch e := ev.(type) {
			case *kafka.Message:
				// A Kafka message has been received.
				// Extract timestamp, falling back to current time if unavailable.
				timestamp := e.Timestamp.UnixMilli()
				if e.TimestampType == kafka.TimestampNotAvailable || timestamp == 0 {
					timestamp = time.Now().UnixMilli() // Fallback to current time
				}

				// Construct a DataPoint. In a real application, 'e.Value' would be decoded
				// from a specific format (e.g., JSON, Protobuf) into a structured payload.
				dp := DataPoint{
					ID:        fmt.Sprintf("%s-%d-%d", *e.TopicPartition.Topic, e.TopicPartition.Partition, e.TopicPartition.Offset),
					Timestamp: timestamp,
					Payload:   map[string]interface{}{"value": string(e.Value)}, // Basic example: store raw value as string
					Source:    kc.SourceID(),
				}

				// Attempt to send the DataPoint to the processing channel.
				// This select ensures that the goroutine can still respond to stop signals
				// even if the data channel is blocked.
				select {
				case kc.dataChan <- dp:
					// Data point sent successfully. Now, explicitly commit the offset.
					_, err := kc.consumer.CommitMessage(e) // Commit the offset for the processed message
					if err != nil {
						log.Printf("Failed to commit offset for message %v: %v", e, err)
					}
				case <-ctx.Done():
					log.Printf("Context cancelled while sending data for topic '%s', stopping.", kc.config.Topic)
					return
				case <-kc.quitChan:
					log.Printf("Stop signal received while sending data for topic '%s', stopping.", kc.config.Topic)
					return
				}
			case kafka.Error:
				// Handle Kafka errors. Many are non-fatal, but some can indicate serious issues.
				log.Printf("Kafka Consumer Error (Topic: '%s'): %v (Code: %v)", kc.config.Topic, e, e.Code())
				if e.IsFatal() || e.Code() == kafka.ErrAllBrokersDown {
					// Fatal error, typically means the consumer cannot recover without intervention.
					log.Printf("Fatal Kafka error for topic '%s', stopping consumer.", kc.config.Topic)
					return
				}
			case kafka.PartitionEOF:
				// End of partition event. Informational, not an error.
				// log.Printf("Reached end of partition %v for topic '%s'\n", e, kc.config.Topic)
			case kafka.OffsetsCommitted:
				// Offsets committed event. Informational.
				// log.Printf("Offsets committed: %v\n", e)
			default:
				// Ignore other event types from the Kafka client.
				// log.Printf("Ignored Kafka event: %v\n", e)
			}
		}
	}
}

// Stop gracefully closes the Kafka consumer.
// It signals the `consumeMessages` goroutine to stop and then closes the Kafka client.
func (kc *KafkaConsumer) Stop() error {
	close(kc.quitChan) // Signal the consuming goroutine to exit

	// Give the goroutine a small grace period to pick up the signal and exit cleanly.
	time.Sleep(100 * time.Millisecond)

	// Close the underlying Kafka consumer client.
	err := kc.consumer.Close()
	if err != nil {
		return fmt.Errorf("failed to close Kafka consumer: %w", err)
	}
	return nil
}

// SourceID returns a unique identifier for this specific Kafka ingestion source.
func (kc *KafkaConsumer) SourceID() string {
	return fmt.Sprintf("kafka-%s-%s", kc.config.GroupID, kc.config.Topic)
}
