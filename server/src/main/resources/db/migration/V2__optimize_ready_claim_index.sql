-- Replace global FIFO READY index with task-type-leading partial index based on
-- PostgreSQL 17 EXPLAIN (ANALYZE, BUFFERS) verification (ADR-0005).
-- Enables direct B-tree index seeks for task_type = ANY(:supportedTypes) under both
-- single-type skewed queues and multi-type worker pools.

DROP INDEX IF EXISTS idx_task_instances_ready_claim;

CREATE INDEX idx_task_instances_ready_claim
    ON task_instances (task_type ASC, ready_at ASC, id ASC)
    WHERE state = 'READY';
