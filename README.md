# Go Kafka Outbox (Clean Architecture)

## Description

This is a Go clean architecture template built around reliable Kafka eventing. It
ships a small contact-management API (users, contacts, and addresses) that doubles
as a reference for layered design, transactional persistence, and the transactional
outbox pattern for at-least-once event publishing.

The project builds two binaries that share the `internal` packages and talk to
each other only through Kafka events:

- `cmd/web` runs the HTTP API. It reads and writes the database and records events
  in an outbox. It does not connect to Kafka.
- `cmd/worker` runs the background services: the outbox relay that publishes events
  to Kafka, and the consumers that read them back.

## Architecture

![Clean Architecture](architecture.png)

1. External system perform request (HTTP, gRPC, Messaging, etc)
2. The Delivery creates various Model from request data
3. The Delivery calls Use Case, and execute it using Model data
4. The Use Case create Entity data for the business logic
5. The Use Case calls Repository, and execute it using Entity data
6. The Repository use Entity data to perform database operation
7. The Repository perform database operation to the database
8. The Use Case create various Model for Gateway or from Entity data
9. The Use Case calls Gateway, and execute it using Model data
10. The Gateway using Model data to construct request to external system 
11. The Gateway perform request to external system (HTTP, gRPC, Messaging, etc)

## Application Architecture

The application applies that flow as a set of layers whose dependencies point
inward. Each layer knows only the layer below it, so delivery details never leak
into business logic and the database shape never leaks into the API.

| Layer | Package | Responsibility |
| --- | --- | --- |
| Delivery | `internal/delivery` | Accept input over HTTP or Kafka, map it to models, and call a use case |
| Use Case | `internal/usecase` | Run business logic, own the database transaction, and enqueue events |
| Repository | `internal/repository` | Read and write entities through GORM |
| Gateway | `internal/gateway` | Send data to external systems, such as the Kafka dispatcher |
| Entity | `internal/entity` | Structs mapped to database rows |
| Model | `internal/model` | Request, response, and event DTOs, plus converters to and from entities |

### Project Layout

```
.
├── cmd
│   ├── web              HTTP API server (no Kafka connection)
│   └── worker           Outbox relay and Kafka consumers
├── internal
│   ├── config           Viper, GORM, Fiber, Kafka, Logrus, validator, and Bootstrap wiring
│   ├── delivery
│   │   ├── http         Controllers, routes, and auth middleware
│   │   └── messaging    Kafka consumers and the idempotency wrapper
│   ├── entity           Database-mapped structs
│   ├── gateway
│   │   └── messaging    Kafka dispatcher used by the outbox relay
│   ├── model            DTOs and converters
│   ├── repository       Data access over GORM
│   └── usecase          Business logic, transactions, and the outbox relay
├── db/migrations        SQL migrations
├── api                  API spec
└── config.json          Configuration
```

### Request Flow (HTTP)

1. A controller parses the request body into a model and calls the use case
2. The use case opens a transaction, validates the request, and writes the entity through a repository
3. In the same transaction, the use case enqueues an event into the outbox
4. The use case commits, and the response model returns to the controller as JSON

### Event Flow (Worker)

1. The outbox relay polls pending rows, publishes them to Kafka, and marks them published
2. A consumer reads its topic, and the idempotency wrapper runs the handler once per message

See [Reliable Eventing](#reliable-eventing-transactional-outbox) for the guarantees
behind the event flow.

## Tech Stack

- Golang : https://github.com/golang/go
- PostgreSQL (Database) : https://github.com/postgres/postgres
- Apache Kafka : https://github.com/apache/kafka

## Framework & Library

- GoFiber (HTTP Framework) : https://github.com/gofiber/fiber
- GORM (ORM) : https://github.com/go-gorm/gorm
- Viper (Configuration) : https://github.com/spf13/viper
- Golang Migrate (Database Migration) : https://github.com/golang-migrate/migrate
- Go Playground Validator (Validation) : https://github.com/go-playground/validator
- Logrus (Logger) : https://github.com/sirupsen/logrus
- Sarama (Kafka Client) : https://github.com/IBM/sarama

## Reliable Eventing (Transactional Outbox)

Events are not published to Kafka directly from the API. Publishing after the
database commit risks losing events if the broker is down or the process dies
between the commit and the publish.

Instead, the use case writes an `outbox_messages` row in the **same transaction**
as the business change, so the change and the event commit atomically. The worker
runs an **outbox relay** that polls pending rows, publishes them to Kafka, and
marks them published.

1. API use case: write entity + write outbox row (one transaction), then commit
2. Worker relay: poll outbox, publish to Kafka, mark published

Because of this, the **API never connects to Kafka** ; only the worker does. If the
producer is disabled (`kafka.producer.enabled: false`), the relay does not start and
events accumulate in the outbox until it is enabled.

### Poison Messages

A message that keeps failing to publish would otherwise block the queue. The relay
tracks `retry_count` per message and, once a message passes `outbox.max_retries`,
moves it to the `FAILED` status (dead-letter) with the last error recorded, then
moves on. Dead-lettered messages are excluded from polling. Failures below the limit
keep the message `PENDING` and stop the current batch so ordering is preserved on the
next poll.

### Consumer Idempotency

Delivery is at-least-once, so a consumer can see the same message more than once. Each
consumer runs inside `NewIdempotentConsumer`, which, in a single transaction, checks
the `processed_messages` table for the `(topic, partition, offset)` tuple, runs the
handler, and records the message as processed. A redelivered message is skipped. Any
database writes a handler performs commit atomically with that record, giving an
exactly-once effect.

Outbox and relay behavior is configured under the `outbox` key in `config.json`
(`poll_interval_seconds`, `batch_size`, `max_retries`).

## Configuration

All configuration is in the `config.json` file, loaded by Viper.

- `web` : HTTP server port and prefork flag
- `log` : Logrus level (1 panic through 6 trace)
- `database` : PostgreSQL connection and pool settings
- `kafka` : broker address, consumer group, offset reset, and a `producer.enabled` flag
- `outbox` : relay `poll_interval_seconds`, `batch_size`, and `max_retries`

## API Spec

All API Spec is in `api` folder.

## Database Migration

All database migration is in `db/migrations` folder.

### Create Migration

```shell
migrate create -ext sql -dir db/migrations create_table_xxx
```

### Run Migration

```shell
migrate -database "postgres://root:@localhost:5432/go-kafka-outbox-clean?sslmode=disable" -path db/migrations up
```

## Run Application

### Run unit test

```bash
go test -v ./test/
```

### Run web server

```bash
go run cmd/web/main.go
```

### Run worker

```bash
go run cmd/worker/main.go
```