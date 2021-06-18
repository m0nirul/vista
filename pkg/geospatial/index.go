package geospatial

import (
	"log"
)

// GeoPoint represents a simple geographical point.
type GeoPoint struct {
	Latitude  float64
	Longitude float64
	ID        string // Unique identifier for the point
}

// SpatialIndexer defines an interface for geospatial indexing capabilities.
type SpatialIndexer interface {
	Add(point GeoPoint) error
	Query(bbox BoundingBox) ([]GeoPoint, error)
	// ... other spatial operations like Update, Delete, K-NN search, etc.
}

// BoundingBox represents a rectangular area for spatial queries.
type BoundingBox struct {
	MinLat, MinLon float64
	MaxLat, MaxLon float64
}

// QuadtreeIndexer is a basic implementation of a SpatialIndexer using a Quadtree concept.
// This is a simplified mock for demonstration purposes.
type QuadtreeIndexer struct {
	points []GeoPoint // In a real implementation, this would be a complex tree structure
}

// NewQuadtreeIndexer creates a new instance of QuadtreeIndexer.
func NewQuadtreeIndexer() *QuadtreeIndexer {
	return &QuadtreeIndexer{
		points: make([]GeoPoint, 0),
	}
}

// Add inserts a geospatial point into the index.
// This mock simply appends to a slice. A real Quadtree would insert into the tree structure.
func (q *QuadtreeIndexer) Add(point GeoPoint) error {
	q.points = append(q.points, point)
	log.Printf("QuadtreeIndexer: Added point %s (%.4f, %.4f)", point.ID, point.Latitude, point.Longitude)
	return nil
}

// Query retrieves points within the specified bounding box.
// This mock iterates through all points. A real Quadtree would traverse the tree efficiently.
func (q *QuadtreeIndexer) Query(bbox BoundingBox) ([]GeoPoint, error) {
	log.Printf("QuadtreeIndexer: Querying points within BBox [%.2f, %.2f] to [%.2f, %.2f]",
		bbox.MinLat, bbox.MinLon, bbox.MaxLat, bbox.MaxLon)

	var results []GeoPoint
	for _, p := range q.points {
		if p.Latitude >= bbox.MinLat && p.Latitude <= bbox.MaxLat &&
			p.Longitude >= bbox.MinLon && p.Longitude <= bbox.MaxLon {
			results = append(results, p)
		}
	}
	return results, nil
}
