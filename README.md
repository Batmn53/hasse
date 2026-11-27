# Hasse

Production-oriented distributed DAG workflow orchestration engine built with Java 21, Spring Boot 4.2, PostgreSQL 17, Redis 7.4, and gRPC/Protocol Buffers.

## Architecture Modules

- `:proto` — Shared Protocol Buffers & gRPC contract (`com.hasse.proto.v1`)
- `:server` — Control plane (REST API, Flyway migrations, `JdbcClient` SQL persistence, DAG validation, scheduling/fencing state machine)
- `:worker` — Isolated execution plane communicating with `:server` exclusively via gRPC (zero DB/Redis dependencies)
- `:loadgen` — Benchmark and workload driver (Phase 6)

## Quickstart (Docker Only — No Local Java Required)

Start PostgreSQL, Redis, Hasse Server, and one Hasse Worker:
```cmd
docker compose up --build
```
Or run in the background with scaled worker replicas:
```cmd
docker compose up -d --build --scale worker=2
```
Stop all services (add `-v` to also reset the PostgreSQL volume):
```cmd
docker compose down
```

Check server and worker readiness:
```cmd
curl http://localhost:8080/actuator/health/readiness
```

Run the live container `SIGKILL` recovery verification script (scales to 2 workers, kills the active owner via `SIGKILL`, and verifies the surviving worker completes the run):
```cmd
scripts\verify-worker-sigkill-recovery.cmd
```

> **gRPC Security Note (Phase 3):** gRPC (`WorkerCoordinatorService` on port `9090`) currently runs plaintext without transport authentication. `compose.yaml` binds port `9090` only to `127.0.0.1` (`127.0.0.1:9090`).

Run the full build, worker-isolation check, unit tests, and real PostgreSQL/Redis Testcontainers suite:
```cmd
docker compose run --rm test
```

Run a single module's checks (for example `:server:test`):
```cmd
docker compose run --rm test :server:test
```

*(Optional: if you have JDK 21 installed locally, `gradlew.bat check` runs the same suite directly on Windows.)*
