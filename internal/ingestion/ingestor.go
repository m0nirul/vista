package ingestion

import "context"

// Message represents a generic data point ingested from a source.
type Message struct {
	ID        string                 `json:"id"`
	Payload   []byte                 `json:"payload"`
	Timestamp int64                  `json:"timestamp"`
	Metadata  map[string]interface{} `json:"metadata"`
}

// Ingestor defines the interface for data ingestion sources.
// Implementations should handle connecting to a source, consuming data,
// and pushing standardized Message objects into the provided channel.
type Ingestor interface {
	// Run starts the ingestion process. It blocks until the context is cancelled
	// or an unrecoverable error occurs. Ingested messages are pushed to msgChan.
	Run(ctx context.Context, msgChan chan<- Message) error
	// Stop gracefully shuts down the ingestor, releasing any resources.
	Stop() error
	// Name returns the unique name of the ingestor instance.
	Name() string
}
