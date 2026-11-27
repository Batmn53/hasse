# ADR-0005: READY Claim Partial Index Column Ordering via EXPLAIN (ANALYZE, BUFFERS)

- **Status:** Accepted (Implemented in `V2__optimize_ready_claim_index.sql`)
- **Date:** 2026-11-27

## Context
Workers claim `READY` tasks using:
```sql
SELECT id
FROM task_instances
WHERE state = 'READY'
  AND task_type = ANY(:supportedTypes)
ORDER BY ready_at ASC, id ASC
LIMIT :batchSize
FOR UPDATE SKIP LOCKED;
```
Flyway `V1__initial_schema.sql` initially created `idx_task_instances_ready_claim` on `(ready_at ASC, id ASC) INCLUDE (task_type) WHERE state = 'READY'`. Under Approved Condition 3, we empirically evaluated `(ready_at, id) INCLUDE (task_type)` against `(task_type, ready_at, id)` using real PostgreSQL 17.12 `EXPLAIN (ANALYZE, BUFFERS)` across 25,000 rows (20,000 historical `SUCCEEDED`, 4,800 older `'heavy'` `READY` rows, and 200 newer `'fast'`, `'io'`, `'cpu'`, `'net'` `READY` rows).

## Observed `EXPLAIN (ANALYZE, BUFFERS)` Plans (PostgreSQL 17.12)

### Variant A — V1 Index `(ready_at ASC, id ASC) INCLUDE (task_type) WHERE state = 'READY'`
- **Single-type worker (`'fast'` under 4,800 head-of-line `'heavy'` skew):**
```text
Limit  (cost=1089.20..1089.33 rows=10 width=30) (actual time=0.666..0.671 rows=10 loops=1)
  Buffers: shared hit=216
  ->  LockRows  (cost=1089.20..1089.33 rows=10 width=30) (actual time=0.665..0.669 rows=10 loops=1)
        Buffers: shared hit=216
        ->  Sort  (cost=1089.20..1089.23 rows=10 width=30) (actual time=0.658..0.659 rows=10 loops=1)
              Sort Key: ready_at, id
              Sort Method: quicksort  Memory: 27kB
              Buffers: shared hit=206
              ->  Bitmap Heap Scan on task_instances  (cost=157.28..1089.04 rows=10 width=30) (actual time=0.601..0.627 rows=50 loops=1)
                    Recheck Cond: ((state)::text = 'READY'::text)
                    Filter: ((task_type)::text = ANY ('{fast}'::text[]))
                    Rows Removed by Filter: 4950
                    Heap Blocks: exact=174
                    Buffers: shared hit=206
                    ->  Bitmap Index Scan on idx_task_instances_ready_claim  (cost=0.00..157.28 rows=5000 width=0) (actual time=0.125..0.125 rows=5000 loops=1)
                          Buffers: shared hit=32
Planning Time: 0.565 ms
Execution Time: 0.715 ms
```
- **Multi-type worker (`'fast','io','cpu','net'`):**
```text
Limit  (cost=0.28..463.82 rows=10 width=30) (actual time=0.900..0.908 rows=10 loops=1)
  Buffers: shared hit=207
  ->  LockRows  (cost=0.28..1854.43 rows=40 width=30) (actual time=0.900..0.906 rows=10 loops=1)
        Buffers: shared hit=207
        ->  Index Scan using idx_task_instances_ready_claim on task_instances  (cost=0.28..1854.03 rows=40 width=30) (actual time=0.893..0.896 rows=10 loops=1)
              Filter: (((state)::text = 'READY'::text) AND ((task_type)::text = ANY ('{fast,io,cpu,net}'::text[])))
              Rows Removed by Filter: 4800
              Buffers: shared hit=197
Planning Time: 0.083 ms
Execution Time: 0.933 ms
```

### Variant B — V2 Index `(task_type ASC, ready_at ASC, id ASC) WHERE state = 'READY'`
- **Single-type worker (`'fast'` under 4,800 head-of-line `'heavy'` skew):**
```text
Limit  (cost=25.35..25.48 rows=10 width=30) (actual time=0.061..0.066 rows=10 loops=1)
  Buffers: shared hit=17 read=2
  ->  LockRows  (cost=25.35..25.48 rows=10 width=30) (actual time=0.061..0.065 rows=10 loops=1)
        Buffers: shared hit=17 read=2
        ->  Sort  (cost=25.35..25.38 rows=10 width=30) (actual time=0.057..0.058 rows=10 loops=1)
              Sort Key: ready_at, id
              Sort Method: quicksort  Memory: 27kB
              Buffers: shared hit=7 read=2
              ->  Index Scan using idx_task_instances_ready_claim_type_first on task_instances  (cost=0.28..25.19 rows=10 width=30) (actual time=0.026..0.042 rows=50 loops=1)
                    Index Cond: ((task_type)::text = ANY ('{fast}'::text[]))
                    Filter: ((state)::text = 'READY'::text)
                    Buffers: shared hit=7 read=2
Planning Time: 0.298 ms
Execution Time: 0.096 ms
```
- **Multi-type worker (`'fast','io','cpu','net'`):**
```text
Limit  (cost=95.71..95.83 rows=10 width=30) (actual time=0.143..0.148 rows=10 loops=1)
  Buffers: shared hit=40 read=4
  ->  LockRows  (cost=95.71..96.21 rows=40 width=30) (actual time=0.142..0.146 rows=10 loops=1)
        Buffers: shared hit=40 read=4
        ->  Sort  (cost=95.71..95.81 rows=40 width=30) (actual time=0.138..0.138 rows=10 loops=1)
              Sort Key: ready_at, id
              Sort Method: quicksort  Memory: 34kB
              Buffers: shared hit=30 read=4
              ->  Index Scan using idx_task_instances_ready_claim_type_first on task_instances  (cost=0.28..94.84 rows=40 width=30) (actual time=0.032..0.097 rows=200 loops=1)
                    Index Cond: ((task_type)::text = ANY ('{fast,io,cpu,net}'::text[]))
                    Filter: ((state)::text = 'READY'::text)
                    Buffers: shared hit=30 read=4
Planning Time: 0.250 ms
Execution Time: 0.180 ms
```

## Decision
Adopt **Variant B** (`(task_type ASC, ready_at ASC, id ASC) WHERE state = 'READY'`) via Flyway migration `V2__optimize_ready_claim_index.sql`.

## Rationale & Trade-Offs
- Variant A scanned/filtered through all 4,800–4,950 older head-of-line `'heavy'` `READY` rows (`207–216` shared buffer hits, `0.715–0.933 ms`).
- Variant B enabled PostgreSQL 17 to execute direct B-tree `Index Cond` seeks for `task_type = ANY(...)`, reducing execution time by **~7.4× (single-type)** and **~5.2× (multi-type)** and cutting buffer accesses by **~5×–11×** with `0` filtered non-matching rows.
- Trade-off: multi-type workers perform a tiny in-memory `Sort` (`quicksort Memory: 34kB`) across matching type slices instead of reading a single globally sorted FIFO stream, which is negligible for claim batches and prevents head-of-line queue blocking across heterogeneous task types.
