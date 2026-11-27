# Hasse

Production-oriented distributed DAG workflow orchestration engine built with Java 21, Spring Boot 4.2, PostgreSQL 17, Redis 7.4, and gRPC/Protocol Buffers.

## Architecture Modules

- `:proto` — Shared Protocol Buffers & gRPC contract (`com.hasse.proto.v1`)
- `:server` — Control plane (REST API, Flyway migrations, `JdbcClient` SQL persistence, DAG validation, scheduling/fencing state machine)
- `:worker` — Isolated execution plane communicating with `:server` exclusively via gRPC (zero DB/Redis dependencies)
- `:loadgen` — Benchmark and workload driver (Phase 6)

## Quickstart (Docker Only — No Local Java Required)

Start PostgreSQL, Redis, and Hasse Server:
```cmd
docker compose up --build
```
*(Or pass `-d` to run in the background, and stop with `docker compose down`, or `docker compose down -v` to also reset the database volume.)*

Check server readiness:
```cmd
curl http://localhost:8080/actuator/health/readiness
```

Run the full build, worker-isolation check, unit tests, and real PostgreSQL/Redis Testcontainers suite:
```cmd
docker compose run --rm test
```

Run a single module's checks (for example `:server:test`):
```cmd
docker compose run --rm test :server:test
```

*(Optional: if you have JDK 21 installed locally, `gradlew.bat check` runs the same suite directly on Windows.)*
