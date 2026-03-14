# Event-Driven User Activity Tracking Service

A robust, decoupled system for tracking user activities using Python (FastAPI), RabbitMQ, and MySQL, all containerized with Docker.

## 🚀 Overview

This project implements an event-driven architecture to handle real-time user activity streams. It consists of two primary microservices:

1.  **Producer Service (API)**: A FastAPI-based REST API that accepts user activity events and publishes them to a RabbitMQ queue.
2.  **Consumer Service**: A dedicated background worker that subscribes to the RabbitMQ queue, processes messages, and persists them into a MySQL database.

### Architectural Benefits
-   **Decoupling**: The API doesn't wait for database persistence, ensuring high responsiveness.
-   **Scalability**: The consumer can be scaled independently of the producer to handle heavy loads.
-   **Resilience**: RabbitMQ ensures messages are not lost if the consumer or database is temporarily unavailable.

## 🛠️ Quick Start

### Prerequisites
-   Docker and Docker Compose installed.

### Setup Instructions

1.  **Clone the repository**:
    ```bash
    git clone <repository-url>
    cd EventDriven
    ```

2.  **Configure Environment**:
    Review `.env.example`. Most defaults are set for Docker Compose, but you can create a `.env` file for custom configurations.

3.  **Launch the stack**:
    ```bash
    docker-compose up --build
    ```

4.  **Verify services**:
    - Producer API: `http://localhost:8000/health`
    - Consumer Health: `http://localhost:8001/health`
    - RabbitMQ Management: `http://localhost:15672` (guest/guest)

## 📖 API Documentation

### Track Event
- **Endpoint**: `POST /api/v1/events/track`
- **Description**: Receives user activity events.
- **Request Body**:
    ```json
    {
      "user_id": 123,
      "event_type": "page_view",
      "timestamp": "2023-10-27T10:00:00Z",
      "metadata": {
        "page_url": "/products/item-xyz",
        "session_id": "abc123"
      }
    }
    ```
- **Responses**:
    - `202 Accepted`: Event successfully queued.
    - `400 Bad Request`: Validation error (Missing fields or invalid types).
    - `500 Internal Server Error`: Critical infrastructure failure.

## 📸 Screenshots
*(Optional) Placeholders for demonstrating functionality:*
- **Successful API Call**: ![API Call](https://via.placeholder.com/800x400?text=Successful+API+Call+via+Postman/cURL)
- **Database Records**: ![DB Records](https://via.placeholder.com/800x400?text=MySQL+user_activities+table+records)
- **RabbitMQ Dashboard**: ![RabbitMQ UI](https://via.placeholder.com/800x400?text=RabbitMQ+Management+Dashboard)


## 🧪 Running Tests

Automated tests are integrated into the project.

### Integration Test
Run the following to verify the end-to-end flow:
```bash
docker-compose exec producer-service pytest tests/test_integration.py
```

## 🏗️ Technical Implementation Details

### Producer Service (Python/FastAPI)
- Uses `pydantic` for strict request validation.
- Implements `pika` for RabbitMQ communication with automatic reconnection logic.
- Graceful shutdown handles `SIGTERM/SIGINT` to close connections properly.

### Consumer Service (Python)
- Standalone worker with logic to re-establish dropped database or queue connections.
- Implements parallel health check endpoint on port 8001 using a lightweight thread.
- Processes metadata as JSON objects stored in MySQL's native JSON/Text type.

### Resilience and Error Handling
- **Database Availability**: The consumer retries connection if MySQL is not immediately ready.
- **Message Durability**: RabbitMQ is configured with durable queues and persistent messages.
- **Malformed Messages**: Errors during message processing are logged, and messages are acknowledged to prevent blocking the entire pipeline.

## 📝 Discussion: Challenges & Solutions

### Challenge 1: Service Startup Ordering
**Problem**: The consumer service would often fail if RabbitMQ or MySQL weren't fully initialized.
**Solution**: Implemented Docker Compose health checks combined with robust retry logic in the Python services. This ensures that even if a service starts slightly before its dependency is "ready", it will gracefully wait and reconnect.

### Challenge 2: Metadata Portability
**Problem**: Handling varying structures of event metadata.
**Solution**: Used MySQL's `JSON` type (or `TEXT` fallback logic) to allow flexible sub-structures without requiring schema migrations for every new event type.

### Challenge 3: Parallel Health Monitoring
**Problem**: The consumer service is a blocking look-up (`start_consuming`). How to expose a health check port?
**Solution**: Implemented a daemonized `HTTPServer` thread within the consumer process to respond to health requests without interfering with message consumption.
