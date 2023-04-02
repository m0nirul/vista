package ingestion

import (
	"context"
)

// DataPoint represents a generic piece of geospatial data ingested.
// This structure is designed to be flexible and can be extended with
// specific geospatial fields (e.g., Lat, Lon, GeoJSON) in future commits.
type DataPoint struct {
	ID        string                 `json:"id"`         // Unique identifier for the data point
	Timestamp int64                  `json:"timestamp"`  // Unix epoch milliseconds
	Payload   map[string]interface{} `json:"payload"`    // Raw data payload, often JSON decoded
	Source    string                 `json:"source"`     // Identifier for the ingestion source
}

// Ingestor defines the interface for data ingestion sources.
// It provides methods to start and stop data consumption and
// to provide a channel for ingested DataPoint objects.
// This abstraction allows for easily plugging in different data sources
// (e.g., Kafka, MQTT, file feeds) into the Vista framework.
type Ingestor interface {
	// Start initiates the ingestor's consumption process.
	// It returns a read-only channel where DataPoint objects will be delivered.
	// The provided context allows for external cancellation of the ingestion routine.
	Start(ctx context.Context) (<-chan DataPoint, error)

	// Stop gracefully shuts down the ingestor, releasing any resources.
	Stop() error

	// SourceID returns a unique identifier for this specific ingestion source instance.
	SourceID() string
}
