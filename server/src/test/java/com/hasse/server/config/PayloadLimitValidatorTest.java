package com.hasse.server.config;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hasse.server.config.HasseProperties.Dag;
import com.hasse.server.config.HasseProperties.Defaults;
import com.hasse.server.config.HasseProperties.Limits;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class PayloadLimitValidatorTest {

    private final PayloadLimitValidator validator = new PayloadLimitValidator(
            new HasseProperties(
                    new Dag(1, 500, 2500),
                    new Limits(262_144, 262_144, 65_536, 65_536),
                    new Defaults(3, 1_000L, 30_000L, 30_000L),
                    null
            )
    );

    @Test
    void enforcesExactDefaultByteBoundariesForWorkflowAndRunPayloads() {
        assertThatCode(() -> validator.validateWorkflowDefinitionBytes(262_144)).doesNotThrowAnyException();
        assertThatThrownBy(() -> validator.validateWorkflowDefinitionBytes(262_145))
                .isInstanceOf(PayloadTooLargeException.class)
                .hasMessageContaining(PayloadLimitValidator.WORKFLOW_DEFINITION_LIMIT)
                .hasMessageContaining("262145")
                .hasMessageContaining("262144");

        assertThatCode(() -> validator.validateRunInputBytes(262_144)).doesNotThrowAnyException();
        assertThatThrownBy(() -> validator.validateRunInputBytes(262_145))
                .isInstanceOf(PayloadTooLargeException.class)
                .hasMessageContaining(PayloadLimitValidator.RUN_INPUT_LIMIT);
    }

    @Test
    void enforcesExact64KiBBoundaryForTaskOutputAndCheckpoint() {
        String max64K = "a".repeat(65_536);
        String over64K = "a".repeat(65_537);

        assertThatCode(() -> validator.validateTaskOutput(max64K)).doesNotThrowAnyException();
        assertThatThrownBy(() -> validator.validateTaskOutput(over64K))
                .isInstanceOf(PayloadTooLargeException.class)
                .hasMessageContaining(PayloadLimitValidator.TASK_OUTPUT_LIMIT)
                .hasMessageContaining("65537")
                .hasMessageContaining("65536");

        assertThatCode(() -> validator.validateCheckpoint(max64K)).doesNotThrowAnyException();
        assertThatThrownBy(() -> validator.validateCheckpointBytes(over64K.getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(PayloadTooLargeException.class)
                .hasMessageContaining(PayloadLimitValidator.CHECKPOINT_LIMIT)
                .hasMessageContaining("65537")
                .hasMessageContaining("65536");
    }

    @Test
    void respectsCustomConfiguredLimits() {
        PayloadLimitValidator custom = new PayloadLimitValidator(
                new HasseProperties(
                        new Dag(1, 500, 2500),
                        new Limits(1024, 512, 256, 128),
                        new Defaults(3, 1_000L, 30_000L, 30_000L),
                        null
                )
        );

        assertThatCode(() -> custom.validateCheckpoint("x".repeat(128))).doesNotThrowAnyException();
        assertThatThrownBy(() -> custom.validateCheckpoint("x".repeat(129)))
                .isInstanceOf(PayloadTooLargeException.class)
                .hasMessageContaining("129")
                .hasMessageContaining("128");
    }
}
