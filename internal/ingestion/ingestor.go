package ingestion

import (
	"context"
	"time"
)

// IngestedMessage represents a standardized message received from an ingestion source.
// It encapsulates the raw payload along with essential metadata for downstream processing.
type IngestedMessage struct {
	ID        string            // A unique identifier for the message (e.g., Kafka offset, MQTT message ID, or UUID)
	Timestamp time.Time         // The time when the message was ingested (or message's inherent timestamp if available)
	Source    string            // The identifier of the ingestion source (e.g., "kafka-topic-A", "mqtt-feed-B")
	Payload   []byte            // The raw message payload bytes
	Metadata  map[string]string // Additional key-value metadata from the source
}

// Ingestor defines the interface for various data ingestion sources.
// Implementations should provide a channel of IngestedMessage for processing
// and an error channel for non-fatal, recoverable ingestion issues.
type Ingestor interface {
	// Start begins the ingestion process. It returns two channels:
	// - `<-chan IngestedMessage`: A channel where successfully ingested messages are sent.
	// - `<-chan error`: A channel for non-fatal errors encountered during ingestion.
	// The provided context is used for graceful shutdown. Both channels are closed
	// when the ingestion routine stops or the context is done.
	Start(ctx context.Context) (<-chan IngestedMessage, <-chan error)
	// Name returns the unique identifier for this specific ingestor instance.
	Name() string
}
