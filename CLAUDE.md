# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Run

```bash
# Build all modules
mvn clean install

# Build a specific module
mvn clean install -pl kafka-intro

# Run a module
mvn spring-boot:run -pl kafka-intro

# Start Kafka infrastructure (Kafka on :9092, Kafdrop UI on :9000)
docker-compose up -d
# ksqlDB server + CLI, on top of the above
docker-compose -f docker-compose-ksql.yml up -d
```

Without Docker: `podman.md` has the equivalent `podman run` for the broker.

## Testing

```bash
# All tests in a module
mvn test -pl kafka-intro

# Single test class
mvn test -pl kafka-intro -Dtest=TestedSenderTest

# Single test method
mvn test -pl kafka-intro -Dtest=TestedSenderTest#sends
```

Tests use JUnit 5 + Spring Boot Test + Mockito. The base class `IntegrationTest` (kafka-intro) spins up a real embedded Kafka context via `@SpringBootTest` and provides helpers for consumer lag assertions and partition assignment waiting.

## Project Structure

Multi-module Maven project (Java 21, Spring Boot 3.5.6, Spring Kafka):

| Module | Purpose |
|---|---|
| `kafka-intro` | Main training module — one package per Kafka pattern under `victor.training.kafka` |
| `kafka-streams` | Kafka Streams topologies (game, words, metrics, notifications, time) |
| `avro` | Avro schema registration and serialization with Schema Registry |
| `kafka-transactions` | Transactional message processing patterns |
| `debezium` | Change-data-capture: Debezium Connect streams Postgres tables to Kafka topics (Postgres + Connect in `debezium/docker-compose.yml`) |
| `patterns/` | 50+ PlantUML sequence diagrams illustrating each pattern |

## Architecture (kafka-intro)

Each sub-package under `victor.training.kafka` (module `kafka-intro`) represents a self-contained pattern:

- **inbox / outbox** — Reliable messaging with deduplication and saga coordination
- **seqno** — Sequence number tracking for ordering guarantees
- **ooo** — Out-of-order message resequencing
- **race** — Optimistic-locking-based race condition handling
- **poison** — Dead-letter topic and poison pill handling
- **dups** — Duplicate detection strategies
- **batch** — Batch consumer processing
- **shedlock** — Distributed scheduling with ShedLock
- **interceptor** — Producer/consumer interceptors for tracing
- **tracing** — HTTP → Kafka → HTTP chain demonstrating OpenTelemetry context propagation
- **compact** — Compacted topic (countries) re-read from the start on every startup
- **schema** — Consumer-side adapter upgrading any schema version of an event to the current one
- **sim** — Exercise: out-of-order events (credit added / offer activated on a SIM) breaking a business rule; fix options listed in a TODO
- **test** — Production code (`TestedSender`, `TestedListener`) exercised by the testing-technique examples in `src/test/.../test`

`intro.Event` is the basic message type: a sealed interface of records (polymorphic JSON via `JsonUtils.sealedJackson`) with inner `Serializer`/`Deserializer` classes referenced by name from `application.yaml`.

Consumer group ID defaults to `app` (configured in `application.yaml`); `application-test.properties` sets `spring.application.name=app-test` and `auto-offset-reset=earliest` (its random-group-id line is commented out).

## Key Config

- `kafka-intro/src/main/resources/application.yaml` — Main config (Kafka bootstrap, H2 TCP at :9099 started by `StartDB`, consumer concurrency=2)
- `kafka-intro/src/test/resources/application-test.properties` — Test overrides (P6Spy SQL logging, scheduled jobs disabled, `auto-offset-reset=earliest`)

## Animated diagrams (patterns/animate)

`python3 patterns/animate/build.py` renders every `patterns/**/*.puml` with PlantUML (`$PLANTUML`, default `plantuml`) into `site/` (gitignored): one HTML page per diagram that reveals it top-down, one click per arrow/note/divider, using `data-source-line`/`class="message"` from PlantUML's SVG (needs a recent PlantUML). A comment line `'&` right above an arrow shows it in the same click as the previous one. The player is `patterns/animate/player.html`; `.github/workflows/patterns.yml` rebuilds and deploys `site/` to GitHub Pages on every push touching `patterns/`. The `.githooks/pre-push` hook runs the same build locally and blocks the push if a diagram fails to render (enable per clone: `git config core.hooksPath .githooks`).

