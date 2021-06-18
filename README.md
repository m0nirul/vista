# Vista

Vista is a real-time geospatial data processing and visualization framework designed to ingest, process, and render high-volume, dynamic geospatial event streams. It enables interactive exploration of spatial data patterns and movements over time.

## Features

*   High-throughput data ingestion from various sources (e.g., Kafka, MQTT, custom feeds).
*   Advanced geospatial indexing and querying capabilities for efficient spatial data retrieval.
*   Real-time aggregation and spatial analytics pipeline.
*   WebSockets API for serving processed data to interactive front-end visualization clients.
*   Extensible plug-in architecture for custom data transformers, event processors, and visualization layers.

## Getting Started

These instructions will get you a copy of the project up and running on your local machine for development and testing purposes.

### Prerequisites

You need to have Go installed on your system.
*   Go 1.22 or higher: [https://golang.org/doc/install](https://golang.org/doc/install)

### Installation

1.  **Clone the repository:**
    ```bash
    git clone https://github.com/vista-project/vista.git
    cd vista
    ```

2.  **Initialize Go modules and download dependencies:**
    ```bash
    go mod tidy
    ```

### Usage

To run the Vista server:

```bash
go run ./cmd/vista
```

The server will start an API on `http://localhost:8080` (or the port specified by the `PORT` environment variable).

**Example API Endpoint:**

You can check the health of the server:

```bash
curl http://localhost:8080/health
```

Expected output: `OK`

**Running with Docker (Future):**

A `Dockerfile` will be added in future iterations for containerized deployment.
