package com.hasse.server.dag;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.CreateWorkflowRequest.RetryPolicySpec;
import com.hasse.server.api.dto.CreateWorkflowRequest.TaskSpec;
import com.hasse.server.config.HasseProperties;
import com.hasse.server.config.HasseProperties.Dag;
import com.hasse.server.config.HasseProperties.Defaults;
import com.hasse.server.config.HasseProperties.Limits;
import com.hasse.server.support.CanonicalJson;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class DagValidatorTest {

    private DagValidator validator;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        validator = new DagValidator(defaultProperties(1, 500, 2500), new CanonicalJson(objectMapper));
    }

    @Test
    void validatesDiamondDagAndComputesDeterministicChecksum() {
        CreateWorkflowRequest reqA = new CreateWorkflowRequest(
                "diamond-wf",
                "Diamond workflow",
                List.of(
                        task("root", "http", List.of()),
                        task("left", "compute", List.of("root")),
                        task("right", "compute", List.of("root")),
                        task("join", "aggregate", List.of("right", "left"))
                )
        );
        CreateWorkflowRequest reqB = new CreateWorkflowRequest(
                "diamond-wf",
                "Diamond workflow",
                List.of(
                        task("join", "aggregate", List.of("left", "right")),
                        task("right", "compute", List.of("root")),
                        task("left", "compute", List.of("root")),
                        task("root", "http", List.of())
                )
        );

        ValidatedDag dagA = validator.validate(reqA);
        ValidatedDag dagB = validator.validate(reqB);

        assertThat(dagA.checksum()).isEqualTo(dagB.checksum());
        assertThat(dagA.topologicalOrder()).containsExactly("root", "left", "right", "join");
        assertThat(dagA.edges()).hasSize(4);
    }

    @Test
    void rejectsSelfLoop() {
        CreateWorkflowRequest req = new CreateWorkflowRequest(
                "self-loop",
                null,
                List.of(task("a", "noop", List.of("a")))
        );

        assertThatThrownBy(() -> validator.validate(req))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("cannot depend on itself");
    }

    @Test
    void rejectsTwoNodeCycleWithExplicitCyclePath() {
        CreateWorkflowRequest req = new CreateWorkflowRequest(
                "two-cycle",
                null,
                List.of(
                        task("a", "noop", List.of("b")),
                        task("b", "noop", List.of("a"))
                )
        );

        assertThatThrownBy(() -> validator.validate(req))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("Cycle detected")
                .hasMessageContaining("a -> b -> a");
    }

    @Test
    void rejectsMultiNodeAndDisconnectedSubgraphCycles() {
        CreateWorkflowRequest multiNode = new CreateWorkflowRequest(
                "multi-cycle",
                null,
                List.of(
                        task("start", "noop", List.of()),
                        task("a", "noop", List.of("start", "c")),
                        task("b", "noop", List.of("a")),
                        task("c", "noop", List.of("b"))
                )
        );
        assertThatThrownBy(() -> validator.validate(multiNode))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("Cycle detected")
                .hasMessageContaining("a -> b -> c -> a");

        CreateWorkflowRequest disconnected = new CreateWorkflowRequest(
                "disconnected-cycle",
                null,
                List.of(
                        task("ok-root", "noop", List.of()),
                        task("ok-leaf", "noop", List.of("ok-root")),
                        task("x", "noop", List.of("y")),
                        task("y", "noop", List.of("x"))
                )
        );
        assertThatThrownBy(() -> validator.validate(disconnected))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("Cycle detected")
                .hasMessageContaining("x -> y -> x");
    }

    @Test
    void rejectsUnknownDependency() {
        CreateWorkflowRequest req = new CreateWorkflowRequest(
                "unknown-dep",
                null,
                List.of(task("a", "noop", List.of("does-not-exist")))
        );

        assertThatThrownBy(() -> validator.validate(req))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("unknown dependency 'does-not-exist'");
    }

    @Test
    void rejectsDuplicateTaskKeysAndDuplicateDependencies() {
        CreateWorkflowRequest duplicateKeys = new CreateWorkflowRequest(
                "dup-keys",
                null,
                List.of(
                        task("a", "noop", List.of()),
                        task("a", "noop", List.of())
                )
        );
        assertThatThrownBy(() -> validator.validate(duplicateKeys))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("Duplicate taskKey 'a'");

        CreateWorkflowRequest duplicateEdges = new CreateWorkflowRequest(
                "dup-edges",
                null,
                List.of(
                        task("a", "noop", List.of()),
                        task("b", "noop", List.of("a", "a"))
                )
        );
        assertThatThrownBy(() -> validator.validate(duplicateEdges))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("duplicate dependency 'a'");
    }

    @Test
    void rejectsEmptyTasksAndOversizedTaskOrEdgeCounts() {
        CreateWorkflowRequest empty = new CreateWorkflowRequest("empty-wf", null, List.of());
        assertThatThrownBy(() -> validator.validate(empty))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("at least 1 task");

        DagValidator tightValidator = new DagValidator(defaultProperties(1, 3, 2), new CanonicalJson(objectMapper));

        CreateWorkflowRequest tooManyTasks = new CreateWorkflowRequest(
                "too-many-tasks",
                null,
                List.of(
                        task("t1", "noop", List.of()),
                        task("t2", "noop", List.of()),
                        task("t3", "noop", List.of()),
                        task("t4", "noop", List.of())
                )
        );
        assertThatThrownBy(() -> tightValidator.validate(tooManyTasks))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("exceeds maximum allowed 3");

        CreateWorkflowRequest tooManyEdges = new CreateWorkflowRequest(
                "too-many-edges",
                null,
                List.of(
                        task("t1", "noop", List.of()),
                        task("t2", "noop", List.of("t1")),
                        task("t3", "noop", List.of("t1", "t2"))
                )
        );
        assertThatThrownBy(() -> tightValidator.validate(tooManyEdges))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("Edge count 3 exceeds maximum allowed 2");
    }

    @Test
    void rejectsInvalidRetryPoliciesTimeoutsAndIdentifiers() {
        List<TaskSpec> badTasks = new ArrayList<>();
        badTasks.add(new TaskSpec("t1", "noop", null, List.of(), new RetryPolicySpec(0, 100L, 1000L), 5000L));
        badTasks.add(new TaskSpec("t2", "noop", null, List.of(), new RetryPolicySpec(3, -1L, 1000L), 5000L));
        badTasks.add(new TaskSpec("t3", "noop", null, List.of(), new RetryPolicySpec(3, 2000L, 1000L), 5000L));
        badTasks.add(new TaskSpec("t4", "noop", null, List.of(), new RetryPolicySpec(3, 100L, 1000L), 0L));
        badTasks.add(new TaskSpec("bad key", "noop", null, List.of(), null, 5000L));
        badTasks.add(new TaskSpec("t5", " ", null, List.of(), null, 5000L));

        CreateWorkflowRequest req = new CreateWorkflowRequest("invalid-policies", null, badTasks);

        assertThatThrownBy(() -> validator.validate(req))
                .isInstanceOf(DagValidationException.class)
                .hasMessageContaining("maxAttempts=0")
                .hasMessageContaining("baseDelayMs=-1")
                .hasMessageContaining("maxDelayMs=1000 must be >= baseDelayMs=2000")
                .hasMessageContaining("timeoutMs=0")
                .hasMessageContaining("invalid taskKey")
                .hasMessageContaining("invalid taskType");
    }

    private TaskSpec task(String key, String type, List<String> dependsOn) {
        return new TaskSpec(key, type, objectMapper.createObjectNode(), dependsOn, null, null);
    }

    private HasseProperties defaultProperties(int minTasks, int maxTasks, int maxEdges) {
        return new HasseProperties(
                new Dag(minTasks, maxTasks, maxEdges),
                new Limits(262_144, 262_144, 65_536, 65_536),
                new Defaults(3, 1_000L, 30_000L, 30_000L),
                null
        );
    }
}
