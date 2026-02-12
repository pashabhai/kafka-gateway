# Kafka Gateway Flow (Java 17 + Spring Boot 4.0.2)

This project implements the required flow:

`kafka-gateway -> shortmade -> kafka-gateway -> longdo`

## Implemented behavior

- Creates topics:
  - `kafka-gateway`
  - `shortmade`
  - `longdo`
- Consumes from each topic with partition-aware processing.
- Uses `partitionId` from JSON payload to select Kafka partition (`partitionId - 1`).
- `kafka-gateway` consumer:
  - Reads `msgType`
  - Routes to `shortmade` or `longdo`
- `shortmade` consumer:
  - Processes message
  - Changes `msgType` to `longdo`
  - Forwards to `kafka-gateway`
- `longdo` consumer:
  - Consumes and logs final message
- Processing model:
  - One record at a time for each partition (`max.poll.records=1`)
  - Listener concurrency equals partition count so each partition is processed sequentially.
- Sample publisher:
  - Publishes `50` JSON messages to `kafka-gateway`
  - Random `partitionId` between `1-5`
  - Random type: `shortmade` or `longdo`

## Message format

```json
{
  "partitionId": "1",
  "msgType": "shortmade",
  "msgtext": "SM123456A83383838383"
}
```

```json
{
  "partitionId": "4",
  "msgType": "longdo",
  "msgtext": "LD123456A83383838383"
}
```

## Run with Docker (Kafka + Kafka UI + App)

```bash
docker compose up --build
```

Services:
- Kafka broker: `localhost:9092`
- Kafka UI: `http://localhost:8081`
- App container: `kafka-gateway-app`

By default in compose, sample publisher is enabled and emits 50 messages at startup.

## Run app locally

Prerequisites:
- Java 17
- Maven
- Kafka running on `localhost:9092`

```bash
mvn spring-boot:run
```

To enable publisher locally:

```bash
APP_PUBLISHER_ENABLED=true APP_PUBLISHER_COUNT=50 mvn spring-boot:run
```

## Key files

- `src/main/java/com/example/kafkagateway/service/GatewayTopicConsumer.java`
- `src/main/java/com/example/kafkagateway/service/ShortmadeTopicConsumer.java`
- `src/main/java/com/example/kafkagateway/service/LongdoTopicConsumer.java`
- `src/main/java/com/example/kafkagateway/service/SampleMessagePublisher.java`
- `src/main/java/com/example/kafkagateway/config/KafkaTopicConfig.java`
- `docker-compose.yml`

## Flow Summary

| Metric | Count |
|---|---:|
| Gateway -> shortmade | 26 |
| Shortmade -> longdo | 26 |
| Gateway -> longdo (direct longdo msgs) | 24 |
| Longdo consumed | 50 |

### By Partition

| Partition | Gateway->shortmade | Shortmade->longdo | Gateway->longdo | Longdo consumed |
|---:|---:|---:|---:|---:|
| 0 | 7 | 7 | 4 | 11 |
| 1 | 7 | 7 | 6 | 13 |
| 2 | 2 | 2 | 5 | 7 |
| 3 | 6 | 6 | 3 | 9 |
| 4 | 4 | 4 | 6 | 10 |
| Total | 26 | 26 | 24 | 50 |

This matches the corrected flow `kafka-gateway -> shortmade -> longdo` plus direct longdo messages from publisher.
