# Notification Service

Event-driven notification microservice: Spring Boot + Kafka (KRaft) + PostgreSQL.

## Run
```bash
docker compose up -d
mvn spring-boot:run

curl -X POST localhost:8080/api/events -H 'Content-Type: application/json' -d '{
  "userId":"u-42","type":"ORDER_PLACED","channels":["EMAIL","SMS"],
  "title":"Order confirmed","body":"Thanks!"}'

curl localhost:8080/api/events/<eventId>/deliveries
```
Tests (need Docker): `mvn test`

## Design
| Concern | Approach |
|---|---|
| Ordering | Record key = `userId` -> one partition per user |
| Idempotency | `notification_delivery` has `UNIQUE(event_id, channel)`; `INSERT ... ON CONFLICT DO NOTHING`; SENT rows are skipped on replay |
| Dual write | Record PENDING -> send -> record SENT. At-least-once to the provider; the provider call receives `eventId:channel` as an idempotency key |
| Retries | `@RetryableTopic`: non-blocking exponential backoff, then `-dlt`; `@DltHandler` marks rows DEAD |
| Pluggable channels | `NotificationSender` strategy + `@ConditionalOnProperty` (`notification.channels.<ch>.enabled`) |

## Known trade-offs (good interview material)
- Non-blocking retries give up strict per-user ordering for retried records. Use blocking retries (`DefaultErrorHandler` + `ExponentialBackOff`) if order matters more than throughput.
- A crash between a successful provider call and the SENT update causes a re-send on replay unless the provider honors the idempotency key.
- Senders are logging stubs; recipient lookup (email/phone/device token) is left out.
- Single-broker settings (replication factor 1) are for local dev only.
