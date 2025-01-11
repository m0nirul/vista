package ingestion

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

// KafkaIngestor implements the Ingestor interface for Kafka sources.
type KafkaIngestor struct {
	name      string
	consumer  *kafka.Consumer
	topic     string
	partition int32 // For simplicity, this example assumes a single partition per ingestor instance. Can be extended.
}

// NewKafkaIngestor creates a new KafkaIngestor instance with the given configuration.
// It prepares a Kafka consumer but does not start consumption immediately.
func NewKafkaIngestor(name, brokers, topic string, partition int32) (*KafkaIngestor, error) {
	conf := &kafka.ConfigMap{
		"bootstrap.servers": brokers,
		"group.id":          "vista-ingestor-group-" + name, // Unique group ID per ingestor for independent offset management
		"auto.offset.reset": "earliest",                      // Start consuming from the beginning if no committed offset is found
	}

	consumer, err := kafka.NewConsumer(conf)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka consumer for %s: %w", name, err)
	}

	return &KafkaIngestor{
		name:      name,
		consumer:  consumer,
		topic:     topic,
		partition: partition,
	},
	nil
}

// Start begins consuming messages from Kafka and sends them to the returned channel.
// It runs in a separate goroutine and respects the provided context for shutdown.
func (ki *KafkaIngestor) Start(ctx context.Context) (<-chan IngestedMessage, <-chan error) {
	messages := make(chan IngestedMessage)           // Channel for successful messages
	errors := make(chan error, 1)                    // Buffered channel for non-fatal errors to prevent blocking

	topicPartition := kafka.TopicPartition{
		Topic:     &ki.topic,
		Partition: ki.partition,
		Offset:    kafka.OffsetBeginning, // Assign to a specific partition and start from beginning
	}
	err := ki.consumer.Assign([]kafka.TopicPartition{topicPartition})
	if err != nil {
		log.Printf("[%s] Failed to assign topic partition %s:%d: %v", ki.name, ki.topic, ki.partition, err)
		errors <- fmt.Errorf("[%s] failed to assign topic partition %s:%d: %w", ki.name, ki.topic, ki.partition, err)
		close(messages)
		close(errors)
		return messages, errors
	}

	log.Printf("[%s] Starting Kafka ingestion from topic '%s', partition %d...", ki.name, ki.topic, ki.partition)

	go func() {
		defer close(messages)
		defer close(errors)
		defer func() {
			if err := ki.consumer.Close(); err != nil {
				log.Printf("[%s] Error closing Kafka consumer for topic '%s': %v", ki.name, ki.topic, err)
			}
			log.Printf("[%s] Kafka consumer closed for topic '%s'.", ki.name, ki.topic)
		}()

		for {
			select {
			case <-ctx.Done():
				log.Printf("[%s] Context cancelled, stopping Kafka ingestor for topic '%s'.", ki.name, ki.topic)
				return
			default:
				ev := ki.consumer.Poll(100) // Poll for 100ms for new events
				if ev == nil {
					continue // No event within the poll interval, try again
				}

				switch e := ev.(type) {
				case *kafka.Message:
					// Create a unique message ID combining topic, partition, and offset
					msgID := fmt.Sprintf("%s-%d-%d", *e.TopicPartition.Topic, e.TopicPartition.Partition, e.TopicPartition.Offset)

					// Populate metadata from Kafka headers and other message properties
					metadata := make(map[string]string)
					if e.Headers != nil {
						for _, h := range e.Headers {
							metadata[h.Key] = string(h.Value)
						}
					}
					metadata["kafka_offset"] = fmt.Sprintf("%d", e.TopicPartition.Offset)
					metadata["kafka_partition"] = fmt.Sprintf("%d", e.TopicPartition.Partition)
					if e.Timestamp.After(time.Time{}) {
						// Use Kafka's timestamp if valid, otherwise use ingestion time
						metadata["kafka_timestamp_type"] = e.TimestampType.String()
					}

					messages <- IngestedMessage{
						ID:        msgID,
						Timestamp: e.Timestamp, // Use Kafka message timestamp
						Source:    ki.name,
						Payload:   e.Value,
						Metadata:  metadata,
					}
					// Optionally commit offset here or rely on automatic group management
					// _, err := ki.consumer.CommitMessage(e)
					// if err != nil { log.Printf("Error committing offset: %v", err) }

				case kafka.Error:
					// Kafka errors can be fatal (e.g., connection issues) or non-fatal (e.g., rebalances).
					// Log and send to error channel, but only stop if it's a fatal error.
					if e.IsFatal() {
						log.Printf("[%s] Fatal Kafka error for topic '%s': %v", ki.name, e)
						errors <- fmt.Errorf("[%s] fatal Kafka error: %w", ki.name, e)
						return // Stop ingestion on fatal errors
					}
					log.Printf("[%s] Non-fatal Kafka error for topic '%s': %v (IsBrokerUp: %t, IsRetriable: %t)", ki.name, ki.topic, e, e.IsBrokerUp(), e.IsRetriable()) 
					errors <- fmt.Errorf("[%s] non-fatal Kafka error: %w", ki.name, e)
				default:
					// Ignore other events like Stats, Log messages, etc.
				}
			}
		}
	}()

	return messages, errors
}

// Name returns the name of this KafkaIngestor instance.
func (ki *KafkaIngestor) Name() string {
	return ki.name
}
