# Outbox Dispatcher

A reliable event dispatcher that implements the Transactional Outbox Pattern using Debezium CDC (Change Data Capture) to capture database events and route them to Apache Kafka topics as CloudEvents.

## Overview

This service monitors a PostgreSQL outbox table for new events, transforms them into CloudEvents format, and publishes them to Kafka topics based on the event type. It ensures reliable, at-least-once delivery of events without the dual-write problem.

## Technologies

### Core Stack
- **Java 21** - Runtime environment
- **Quarkus 3.26** - Supersonic subatomic Java framework
- **Apache Kafka** - Distributed event streaming platform
- **PostgreSQL** - Source database with outbox table

### Key Libraries
- **Debezium 3.3** - Change Data Capture platform
  - `quarkus-debezium-postgres` - [Quarkus extension](https://debezium.io/documentation/reference/3.3/integrations/quarkus-debezium-engine-extension.html) for PostgreSQL 
  - Uses PostgreSQL logical replication with `pgoutput` plugin
  
- **CloudEvents 4.0.1** - Specification for describing event data
  - `cloudevents-json-jackson` - JSON format support with Jackson
  - `cloudevents-kafka` - Kafka protocol binding with serializers and interceptors

- **Kafka Client** - Producer for publishing events
  - Native Quarkus Kafka client integration
  - Async producer with configurable retries and acknowledgments

## CloudEvents Specification

All events are formatted according to the [CloudEvents v1.0 specification](https://cloudevents.io/). This provides a consistent envelope for all events with standardized metadata.

## Routing Strategy

The dispatcher implements a type-based routing strategy where events are routed to Kafka topics based on their CloudEvent type.

### Topic Naming Convention
- **Topic Name = Event Type**: Each event type maps directly to a Kafka topic
- Example: Event with type `user.created` → Published to topic `user.created`

### Routing Flow

```mermaid
graph LR
    A[PostgreSQL Outbox Table] -->|CDC| B[Debezium Capture]
    B --> C[OutboxDispatcher]
    C -->|Parse JSON| D[CloudEvent]
    D -->|Route by Type| E[Kafka Topic]
    
    style A fill:#f9f,stroke:#333,stroke-width:2px
    style E fill:#9f9,stroke:#333,stroke-width:2px
```

1. **Database Write**: Application writes event to outbox table in same transaction as business data
2. **CDC Capture**: Debezium monitors the outbox table via PostgreSQL logical replication
3. **Event Processing**: OutboxDispatcher receives the captured event
4. **CloudEvent Parsing**: JSON data from outbox is deserialized into CloudEvent object
5. **Topic Routing**: CloudEvent is published to Kafka topic named after its type
6. **Partitioning**: CloudEvent ID is used as the Kafka message key for consistent partitioning

### Key Features

- **Automatic Topic Creation**: Topics are created automatically if they don't exist (configurable in Kafka)
- **Partition Key**: Uses CloudEvent ID for deterministic partitioning
- **At-Least-Once Delivery**: Guaranteed by transactional outbox pattern
- **Idempotency**: Event IDs enable consumer-side deduplication
- **Error Handling**: Failed events are logged with full context for troubleshooting

### Configuration

The routing behavior can be configured via `application.properties`:

```properties
# Kafka Producer Configuration
kafka.bootstrap.servers=localhost:9092
kafka.client.id=outbox-dispatcher
kafka.acks=all
kafka.retries=3

# Debezium Configuration
quarkus.debezium.table.include.list=public.outbox_event
quarkus.debezium.slot.name=debezium_service_outbox
```

## Database Schema

Expected outbox table structure:

```sql
CREATE TABLE outbox_event (
    id UUID PRIMARY KEY,
    created_datetime TIMESTAMP,
    type VARCHAR(255),
    data JSONB,
);
```

## Running the Application

### Development Mode
```bash
./mvnw quarkus:dev
```

### Production Build
```bash
./mvnw package
java -jar target/quarkus-app/quarkus-run.jar
```

### Native Build
```bash
./mvnw package -Pnative
./target/outbox-dispatcher-1.0.0-SNAPSHOT-runner
```

## Monitoring

The application provides detailed logging for event processing:
- Successfully parsed and routed events
- Failed event processing with error details
- Kafka producer metrics and partition assignments

## Future Enhancements

- **Dead Letter Queue**: Handle unparseable events
- **Schema Registry**: Integrate with Confluent Schema Registry for schema evolution
- **Metrics**: Export Prometheus metrics for monitoring
- **Topic Name Sanitization**: Handle special characters in event types
- **Batch Processing**: Support for processing multiple events in batches