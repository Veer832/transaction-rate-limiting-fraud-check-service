# Transaction Rate-Limiting & Fraud Check Service

A high-throughput backend service built with **Java** and **Spring Boot** that combines a low-latency **Redis sliding-window rate limiter** with an asynchronous **Apache Kafka** event consumer to detect anomalous transaction velocity and protect payment endpoints from burst traffic.

## Key Features

* **Redis Sliding-Window Rate Limiter:** Protects payment and transfer APIs against burst traffic and abuse using Redis Sorted Sets (`ZSET`) and atomic operations, keeping per-request validation overhead under **15ms**.
* **Asynchronous Fraud & Velocity Checks:** Consumes transaction events from partitioned Apache Kafka topics using manual offset commits (`AckMode.MANUAL`) to evaluate transfer frequency and velocity spikes without blocking synchronous payment paths.
* **Persistent Fraud Alerts & Audit Trail:** Stores flagged transactions, rule evaluations, and risk scores in **PostgreSQL** for compliance review and downstream alerting.
* **Idempotent Event Consumption:** Tracks processed `eventId`s to prevent duplicate fraud alerts during Kafka consumer group rebalances or retries.
* **Dead Letter Topic (DLT) Handling:** Routes malformed or repeatedly failing events to a dedicated `.DLT` topic so partition consumption remains unblocked.

## Tech Stack

* **Language:** Java (17/21)
* **Framework:** Spring Boot, Spring Web, Spring Data JPA, Spring Kafka
* **Messaging:** Apache Kafka
* **Cache / Rate-Limit Store:** Redis (Sorted Sets / Lua scripting)
* **Relational Database:** PostgreSQL
* **Testing:** JUnit 5, Mockito
* **Build Tool:** Maven

## Architecture Overview

```text
Incoming API Request / Transaction Event
        │
        ├──► Synchronous Path: Sliding-Window Rate Limiter (Redis ZSET)
        │       ├── Remove expired timestamps outside window (ZREMRANGEBYSCORE)
        │       ├── Count active requests in window (ZCARD)
        │       ├── Under Limit ──► Record timestamp (ZADD) & Allow (< 15ms)
        │       └── Over Limit  ──► Reject with HTTP 429 Too Many Requests
        │
        └──► Asynchronous Path: Kafka Topic (`transaction-events`)
                │
                ▼  (Partitioned by accountId for strict event ordering)
        [Kafka Consumer Service]
                ├── Check eventId idempotency
                ├── Evaluate velocity rules (e.g., > N transfers in X mins)
                ├── Persist FraudAlert / AuditLog to PostgreSQL
                └── Commit Kafka offset manually (or route failures to .DLT)
```

## Project Structure

```text
src/
├── main/
│   ├── java/com/example/fraudguard/
│   │   ├── config/          # Kafka consumer/producer, Redis, and DLT configuration
│   │   ├── controller/      # Rate-limit check & fraud alert query REST endpoints
│   │   ├── consumer/        # @KafkaListener transaction event consumers
│   │   ├── service/         # Sliding-window rate limiter & velocity rule engine
│   │   ├── repository/      # Spring Data JPA repositories for alerts & processed events
│   │   ├── entity/          # JPA entities (FraudAlert, ProcessedEvent)
│   │   └── exception/       # RateLimitExceededException & global error handler
│   └── resources/
│       └── application.yml  # Kafka brokers, consumer group, Redis, and PostgreSQL config
└── test/
    └── java/com/example/fraudguard/
        └── service/         # Unit tests for rate limiter & velocity rules (JUnit 5 / Mockito)
```

## API Endpoints

### 1. Evaluate API Rate Limit

* **Endpoint:** `POST /api/v1/ratelimit/check`
* **Headers:**
  * `Content-Type: application/json`
* **Sample Request:**
  ```json
  {
    "accountId": "ACC-1001",
    "endpoint": "/api/v1/payments",
    "timestampEpochMs": 1735648200120
  }
  ```
* **Sample Response (`200 OK` - Allowed):**
  ```json
  {
    "allowed": true,
    "remainingRequests": 9,
    "windowSeconds": 60,
    "latencyMs": 6
  }
  ```
* **Sample Response (`429 Too Many Requests` - Throttled):**
  ```json
  {
    "allowed": false,
    "remainingRequests": 0,
    "retryAfterSeconds": 18,
    "message": "Rate limit exceeded for account ACC-1001"
  }
  ```

### 2. Fetch Flagged Fraud Alerts

* **Endpoint:** `GET /api/v1/fraud-alerts?accountId={accountId}`
* **Behavior:** Retrieves velocity rule violations and risk flags stored in PostgreSQL for the given account.

## Configuration & Setup

### Prerequisites

* JDK 17 or 21
* Maven 3.8+
* Apache Kafka 3.x
* Redis 6+
* PostgreSQL 14+

### Environment Variables

```bash
export DB_URL=jdbc:postgresql://localhost:5432/fraud_guard_db
export DB_USERNAME=postgres
export DB_PASSWORD=your_db_password
export REDIS_HOST=localhost
export REDIS_PORT=6379
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_CONSUMER_GROUP=fraud-check-group
```

### Run Locally

```bash
# Run unit tests
mvn test

# Start the application
mvn spring-boot:run
```

## Testing

Unit tests verify sliding-window boundary expirations, burst rejection thresholds, idempotent Kafka message handling, and velocity rule triggers using **JUnit 5** and **Mockito**:

```bash
mvn test
```

## Future Improvements

* Bundle the Redis `ZREMRANGEBYSCORE` + `ZCARD` + `ZADD` commands into an atomic Redis Lua script to eliminate race conditions under extreme concurrency.
* Add dynamic rule thresholds configurable per account tier without restarting the service.
* Add integration tests using Testcontainers for Kafka, Redis, and PostgreSQL.