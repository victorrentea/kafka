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

## Animated diagrams (patterns/index.html)

`patterns/index.html` is a static page that works offline, even opened as `file://` from a fresh clone: it loads `patterns/diagrams.js` (every `.puml` with its SVG, rendered by the local PlantUML), written by the git pre-commit hook `.githooks/pre-commit` → `.githooks/render-diagrams.py` whenever a `patterns/**/*.puml` is staged (enable once per clone: `git config core.hooksPath .githooks`; needs `plantuml` on the PATH; only changed diagrams are re-rendered). Served over http, a `.puml` edited since the last commit is rendered fresh on kroki.io (plantuml.com as fallback) when online. The page then reveals it top-down, one click per arrow/note/divider, using `data-source-line`/`class="message"` from PlantUML's SVG. A comment line `'&` right above an arrow or a note shows it in the same click as the previous one. A file with a `'later`, `'last` or `'N` line (N = 1, 2, 3…) is animated by blocks instead: blank lines separate blocks, one click each; unmarked blocks first (pass 1), then `'N` blocks by N (`'later` = `'2`), `'last` ones at the very end, file order within a pass; `'0` blocks are on screen from the start; blocks tagged with the same `'@name` share one click (e.g. an UPDATE and its COMMIT); arrows map to blocks via `data-source-line`, notes/dividers/frame headers by their order between two arrows. A participant introduced with `create X` (head drawn at the arrow that creates it) shows only from that arrow's click. A `loop`'s content plays twice: right after its last arrow/note, it fades and plays again. `hide footbox` is implied (the viewer appends it unless the file has `show footbox`). GitHub Pages serves the repo from `main` as-is (`.nojekyll`), at `https://victorrentea.github.io/kafka/patterns/`.

Sister diagrams share their styling: `Dual Write - (OK) Outbox Table`, `Dual Write - (OK) CDC (Debezium Kafka Connect)` and `Dual Write - (OK) CDC (Debezium Embedded)` tell the same story (same participants on the left, orange `group#DarkOrange transaction` blocks, green flow, yellow-highlighted `ik`, `alt` for the failure, a dedup note), so a styling change to one goes into the others in the same commit. Same for the KO/OK variants of one problem (e.g. `Concurrent Consumer - …`).
