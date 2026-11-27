package com.hasse.server.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.hasse.server.IntegrationTestBase;
import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Benchmarks READY claim partial index variants on PostgreSQL 17 using real EXPLAIN (ANALYZE, BUFFERS)
 * plans for single-type (skewed) and multi-type worker filters.
 */
@SpringBootTest
class ClaimQueryExplainIntegrationTest extends IntegrationTestBase {

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Test
    void comparesReadyClaimPartialIndexesWithExplainAnalyzeBuffers() {
        UUID defId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();

        seedBenchmarkDataset(defId, runId);
        try {
            jdbcTemplate.execute("ANALYZE task_instances");

            TransactionTemplate tx = new TransactionTemplate(transactionManager);

            // Production V2 index: (task_type ASC, ready_at ASC, id ASC) WHERE state = 'READY'
            List<String> v2Single = runExplainInRollback(tx, false, new String[]{"fast"});
            List<String> v2Multi = runExplainInRollback(tx, false, new String[]{"fast", "io", "cpu", "net"});

            // Baseline V1 index comparison: (ready_at ASC, id ASC) INCLUDE (task_type) WHERE state = 'READY'
            List<String> v1Single = runExplainInRollback(tx, true, new String[]{"fast"});
            List<String> v1Multi = runExplainInRollback(tx, true, new String[]{"fast", "io", "cpu", "net"});

            String report = """
                    === EXPLAIN (ANALYZE, BUFFERS) REPORT ===
                    [Production V2 - (task_type, ready_at, id) WHERE state='READY']
                    -- Single type ('fast' under 4800 head-of-line 'heavy' skew):
                    %s
                    -- Multi type ('fast','io','cpu','net'):
                    %s

                    [Baseline V1 - (ready_at, id) INCLUDE (task_type) WHERE state='READY']
                    -- Single type ('fast' under 4800 head-of-line 'heavy' skew):
                    %s
                    -- Multi type ('fast','io','cpu','net'):
                    %s
                    """.formatted(
                    String.join("\n", v2Single),
                    String.join("\n", v2Multi),
                    String.join("\n", v1Single),
                    String.join("\n", v1Multi)
            );
            System.out.println(report);

            // Production V2 index must execute direct Index Scan on idx_task_instances_ready_claim with Index Cond
            assertThat(String.join("\n", v2Single))
                    .contains("Index Scan using idx_task_instances_ready_claim")
                    .contains("Index Cond:")
                    .doesNotContain("Seq Scan on task_instances");
            assertThat(String.join("\n", v2Multi))
                    .contains("Index Scan using idx_task_instances_ready_claim")
                    .contains("Index Cond:")
                    .doesNotContain("Seq Scan on task_instances");
        } finally {
            cleanupBenchmarkDataset(runId, defId);
        }
    }

    private List<String> runExplainInRollback(TransactionTemplate tx, boolean useLegacyV1Index, String[] types) {
        return tx.execute(status -> {
            status.setRollbackOnly();
            if (useLegacyV1Index) {
                jdbcTemplate.execute("DROP INDEX IF EXISTS idx_task_instances_ready_claim");
                jdbcTemplate.execute("""
                        CREATE INDEX idx_task_instances_ready_claim_v1_baseline
                            ON task_instances (ready_at ASC, id ASC) INCLUDE (task_type)
                            WHERE state = 'READY'
                        """);
                jdbcTemplate.execute("ANALYZE task_instances");
            }

            return jdbcTemplate.query("""
                    EXPLAIN (ANALYZE, BUFFERS)
                    SELECT id
                    FROM task_instances
                    WHERE state = 'READY'
                      AND task_type = ANY(?)
                    ORDER BY ready_at ASC, id ASC
                    LIMIT 10
                    FOR UPDATE SKIP LOCKED
                    """,
                    ps -> {
                        Array arr = ps.getConnection().createArrayOf("varchar", types);
                        ps.setArray(1, arr);
                    },
                    (rs, rowNum) -> rs.getString(1)
            );
        });
    }

    private void seedBenchmarkDataset(UUID defId, UUID runId) {
        jdbcClient.sql("""
                INSERT INTO workflow_definitions (id, name, version, description, definition_json, checksum)
                VALUES (:id, :name, 1, 'benchmark', '{}'::jsonb, :checksum)
                """)
                .param("id", defId)
                .param("name", "explain-bench-" + defId)
                .param("checksum", "bench-" + defId)
                .update();

        int totalRows = 25_000;
        jdbcClient.sql("""
                INSERT INTO workflow_runs (
                    id, root_run_id, replayed_from_run_id, replay_epoch, workflow_definition_id,
                    state, input_payload, total_task_count, non_terminal_task_count,
                    succeeded_task_count, dead_task_count, cancelled_task_count
                )
                VALUES (
                    :id, :id, NULL, 0, :defId,
                    'RUNNING', '{}'::jsonb, :total, 5000,
                    20000, 0, 0
                )
                """)
                .param("id", runId)
                .param("defId", defId)
                .param("total", totalRows)
                .update();

        String[] rareTypes = {"fast", "io", "cpu", "net"};
        jdbcTemplate.batchUpdate("""
                INSERT INTO task_instances (
                    id, workflow_run_id, task_key, task_type, state, pending_deps,
                    idempotency_key, replay_epoch, input_payload,
                    max_attempts, base_delay_ms, max_delay_ms, timeout_ms,
                    ready_at, completed_at
                )
                VALUES (
                    ?, ?, ?, ?, ?, 0,
                    ?, 0, '{}'::jsonb,
                    3, 100, 1000, 30000,
                    CASE WHEN ? = 'READY' THEN statement_timestamp() - (? * INTERVAL '1 millisecond') ELSE NULL END,
                    CASE WHEN ? = 'SUCCEEDED' THEN statement_timestamp() ELSE NULL END
                )
                """,
                new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        UUID taskId = UUID.randomUUID();
                        String key = "t-" + i;
                        boolean isReady = i >= 20_000;
                        String state = isReady ? "READY" : "SUCCEEDED";
                        String type;
                        long readyOffsetMs = 0L;
                        if (!isReady) {
                            type = "heavy";
                        } else {
                            int readyIdx = i - 20_000;
                            if (readyIdx < 4_800) {
                                type = "heavy";
                                // Older ready_at puts 'heavy' at the head of FIFO queue
                                readyOffsetMs = 600_000L - readyIdx;
                            } else {
                                type = rareTypes[(readyIdx - 4_800) % rareTypes.length];
                                readyOffsetMs = 1_000L - (readyIdx - 4_800);
                            }
                        }
                        ps.setObject(1, taskId);
                        ps.setObject(2, runId);
                        ps.setString(3, key);
                        ps.setString(4, type);
                        ps.setString(5, state);
                        ps.setString(6, runId + ":" + key);
                        ps.setString(7, state);
                        ps.setLong(8, readyOffsetMs);
                        ps.setString(9, state);
                    }

                    @Override
                    public int getBatchSize() {
                        return totalRows;
                    }
                });
    }

    private void cleanupBenchmarkDataset(UUID runId, UUID defId) {
        jdbcClient.sql("DELETE FROM task_instances WHERE workflow_run_id = :runId")
                .param("runId", runId)
                .update();
        jdbcClient.sql("DELETE FROM workflow_runs WHERE id = :runId")
                .param("runId", runId)
                .update();
        jdbcClient.sql("DELETE FROM workflow_definitions WHERE id = :defId")
                .param("defId", defId)
                .update();
    }
}
