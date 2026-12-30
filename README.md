# NotifyFlow 🚀

**A distributed, event-driven notification system built with Java 21, Spring Boot, RabbitMQ and PostgreSQL.**

NotifyFlow demonstrates reliable asynchronous communication between independent services, with message acknowledgements, retry handling, dead-letter queues, idempotent consumers, transactional outbox publishing and observability using Prometheus and Grafana.

## Architecture

```mermaid
flowchart TD
    Client[Client]
    User[User Service :8082]
    Producer[Producer :8080]
    DB[(PostgreSQL)]
    Outbox[Transactional Outbox]
    Rabbit{{RabbitMQ}}
    Consumer[Consumer :8081]
    Retry[Retry Queues]
    DLQ[Dead Letter Queues]
    Monitoring[Prometheus]
    Grafana[Grafana]

    Client --> User
    Client --> Producer
    User --> DB
    User --> Outbox
    Outbox --> Rabbit
    Producer --> Rabbit
    Rabbit --> Consumer
    Consumer --> DB
    Consumer --> Retry
    Retry --> Rabbit
    Consumer --> DLQ

    Producer --> Monitoring
    Consumer --> Monitoring
    User --> Monitoring
    Monitoring --> Grafana
```

## Services

| Module | Port | Responsibility |
|---|---:|---|
| `notifyflow-common` | - | Shared event models and messaging constants |
| `notifyflow-producer` | 8080 | Publishes notification events |
| `notifyflow-consumer` | 8081 | Consumes and processes events |
| `notifyflow-user-service` | 8082 | User registration and transactional outbox |

## Key Features

### Event-driven architecture
- Direct, fanout and topic exchanges.
- Routing-key-based message delivery.
- Separate producer and consumer services.
- Persistent message publishing.

### Reliable message delivery
- Publisher confirms and returned-message handling.
- Manual acknowledgement for email processing.
- Configurable consumer concurrency and prefetch.
- At-least-once delivery semantics.

### Retry and dead-letter handling
- Retry queues with 10s, 30s and 60s delays.
- Dead-letter exchanges and queues.
- Permanent and transient failure handling.
- DLQ replay API with replay auditing.

### Idempotent processing
- Duplicate event detection.
- Database-backed processed-event tracking.
- Unique constraint on `(event_id, consumer_name)`.

### Transactional Outbox
- User registration and outbox persistence in one database transaction.
- Scheduled outbox event publishing.
- Batch claiming with `FOR UPDATE SKIP LOCKED`.
- Recovery of events stuck in PROCESSING.
- Retry and failure tracking.

### Observability
- Spring Boot Actuator.
- Micrometer custom metrics.
- Prometheus metrics collection.
- Grafana dashboards.
- Service health and event-processing metrics.

## Technology Stack

| Category | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 4.2.0 |
| Build | Maven |
| Messaging | RabbitMQ 4 |
| Database | PostgreSQL 17 |
| Persistence | Spring Data JPA / Hibernate |
| Monitoring | Prometheus |
| Visualization | Grafana |
| Metrics | Micrometer |
| Integration testing | JUnit 5 / Testcontainers |
| Containerization | Docker |

## Prerequisites

- Java 21
- Maven 3.8+
- Docker
- RabbitMQ 4.x
- PostgreSQL 17
- Git

## Configuration

The application uses environment variables for credentials.

Set the following variables in your shell or IDE run configurations:

```bash
export RABBITMQ_PASSWORD="your-rabbitmq-password"
export DB_PASSWORD="your-database-password"
```

Configure the RabbitMQ and PostgreSQL hosts, ports, usernames and virtual host in the respective `application.properties` files.

Default application ports:

- Producer: `8080`
- Consumer: `8081`
- User Service: `8082`

The default configuration expects RabbitMQ on port `5672` and PostgreSQL on port `5433`.

## Build and Test

From the repository root:

```bash
mvn clean test
```

Docker must be available for integration tests that use Testcontainers.

## Running the Applications

Start and configure RabbitMQ and PostgreSQL first.

Build the Maven reactor:

```bash
mvn clean install -DskipTests
```

Set the required environment variables, then run each Spring Boot application in a separate terminal:

```bash
mvn -f notifyflow-producer/pom.xml spring-boot:run
```

```bash
mvn -f notifyflow-consumer/pom.xml spring-boot:run
```

```bash
mvn -f notifyflow-user-service/pom.xml spring-boot:run
```

The common module is included in the root Maven reactor.

## API Examples

### Publish a topic notification

```bash
curl -X POST http://localhost:8080/api/notifications/topic \
  -H "Content-Type: application/json" \
  -d '{
    "routingKey": "user.registered",
    "message": "Welcome to NotifyFlow"
  }'
```

### Register a user

```bash
curl -X POST http://localhost:8082/api/users \
  -H "Content-Type: application/json" \
  -d '{
    "fullName": "Test User",
    "email": "test@example.com"
  }'
```

### Check application health

```bash
curl http://localhost:8080/actuator/health
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
```

### Inspect Prometheus metrics

```bash
curl http://localhost:8080/actuator/prometheus
curl http://localhost:8081/actuator/prometheus
curl http://localhost:8082/actuator/prometheus
```

## Monitoring

Prometheus scrapes the three Spring Boot services through their Actuator Prometheus endpoints.

![Grafana dashboard](docs/grafana-dashboard.png)

Dashboard JSON: `monitoring/grafana/notifyflow-dashboard.json`. Import it in Grafana and connect a Prometheus data source.

The monitoring configuration is located at:

```text
monitoring/
├── grafana/
│   └── notifyflow-dashboard.json
└── prometheus/
    └── prometheus.yml
```

Useful custom metrics include:

| Metric | Description |
|---|---|
| `notifyflow_events_published_total` | Published notification events |
| `notifyflow_events_processed_total` | Successfully processed events |
| `notifyflow_events_processing_duration_seconds` | Consumer processing duration |
| `notifyflow_outbox_events` | Outbox events grouped by status |
| `notifyflow_outbox_published_total` | Successfully published outbox events |
| `notifyflow_outbox_publish_failures_total` | Outbox publishing failures |

Grafana dashboard panels can visualize event throughput, processing duration, service health and outbox status.

## Testing

The project includes unit and integration tests covering:

- Producer publishing and RabbitMQ integration.
- Consumer idempotency and duplicate delivery.
- Retry lifecycle and dead-letter handling.
- RabbitMQ restart and consumer crash scenarios.
- DLQ replay.
- Transactional outbox publishing.
- Concurrent outbox event claiming.
- End-to-end user registration and notification flow.

Run the complete test suite from the root:

```bash
mvn clean test
```

## Reliability Design

| Scenario | Handling |
|---|---|
| Broker unavailable during outbox publishing | Event remains persisted for retry |
| Publisher interrupted during processing | Stuck PROCESSING events can be recovered |
| Duplicate event delivery | Database-backed idempotency |
| Temporary email processing failure | Delayed retry queues |
| Permanent processing failure | Dead-letter queue |
| Unroutable published message | Publisher returns and diagnostics |

## Design Considerations

- Delivery semantics are at-least-once, not exactly-once.
- Email delivery is simulated rather than connected to an external email provider.
- Outbox events that reach FAILED require an explicit recovery strategy.
- Database schema management currently uses Hibernate configuration.

## Project Status

Core event publishing, consuming, retry handling, DLQ replay, transactional outbox, integration testing and Prometheus/Grafana monitoring have been implemented.

Further improvements can include automated alerting, container orchestration, CI/CD and production deployment.

---

**Built as a hands-on distributed systems engineering project.**

