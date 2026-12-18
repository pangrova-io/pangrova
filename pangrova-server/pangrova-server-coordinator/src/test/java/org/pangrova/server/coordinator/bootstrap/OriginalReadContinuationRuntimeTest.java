package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OriginalReadContinuationRuntimeTest {
    private static final ExecutionAnchor ORIGINAL = new ExecutionAnchor(
            "query", "coordinator", "incarnation", 12, Instant.EPOCH, Instant.EPOCH.plusSeconds(10));

    @Test
    void expiredInitialSnapshotDelegatesToCurrentDurableOutputPreparation() throws Exception {
        var calls = new AtomicInteger();
        assertThat(OriginalReadContinuationRuntime.prepareOriginalExit(ORIGINAL, false, 5, 10, original -> {
            calls.incrementAndGet();
            assertThat(original).isSameAs(ORIGINAL);
            return Optional.of("output");
        })).contains("output");
        assertThat(calls).hasValue(1);
    }

    @Test
    void deniedDurablePreparationRemainsEmpty() throws Exception {
        assertThat(OriginalReadContinuationRuntime.prepareOriginalExit(
                ORIGINAL, false, 5, 10, original -> Optional.<String>empty())).isEmpty();
    }

    @Test
    void terminalAndTimedOutHandoffsDoNotCallPreparation() {
        OriginalReadContinuationRuntime.OriginalOutputPreparation<String> preparation = original -> {
            throw new AssertionError("Stopped handoff cannot prepare OUTPUT");
        };
        assertThatThrownBy(() -> OriginalReadContinuationRuntime.prepareOriginalExit(
                ORIGINAL, true, 5, 10, preparation)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> OriginalReadContinuationRuntime.prepareOriginalExit(
                ORIGINAL, false, 10, 10, preparation)).isInstanceOf(IllegalStateException.class);
    }
}
