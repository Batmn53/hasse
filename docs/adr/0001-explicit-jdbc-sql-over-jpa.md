# ADR-0001: Explicit JdbcClient and SQL Over JPA/Hibernate

- **Status:** Accepted
- **Date:** 2026-11-27

## Context
Hasse's orchestration engine requires deterministic PostgreSQL row locking (`SELECT ... FOR UPDATE SKIP LOCKED`), exact lock ordering (`ORDER BY id ASC FOR UPDATE`), single-statement conditional state transitions (`UPDATE ... WHERE state = 'RUNNING' AND fencing_token = :tok AND lease_expires_at > statement_timestamp()`), transaction-scoped advisory locks, partial indexes, and explicit SQL `EXPLAIN (ANALYZE, BUFFERS)` verification.

## Decision
Use Spring `JdbcClient` and explicit SQL exclusively for all orchestration engine persistence, paired with Flyway SQL migrations (`server/src/main/resources/db/migration`). JPA/Hibernate is prohibited in the orchestration engine.

## Consequences
- **Positive:** Complete control over generated SQL, transaction boundaries, lock acquisition order, PostgreSQL `statement_timestamp()` predicates, `ON CONFLICT DO NOTHING` idempotency inserts, and exact row-update counts for fencing checks.
- **Negative:** Requires explicit `RowMapper` code and manual SQL maintenance in repositories, mitigated by Flyway schema migrations and Testcontainers integration tests verifying every SQL constraint and state transition against real PostgreSQL 17.
