package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.LanceRecordedPlanningExchange;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceRecordedPlanningRunsTest {
    @Test
    void reverseLookupRequiresTheSameLiveScopeAndNeverOutlivesItsDispatch() {
        var runs = new LanceRecordedPlanningRuns(1);
        var run = UUID.randomUUID();
        var command = new LanceRecordedPlanningCommand(1, run, "a".repeat(64));
        var exact = new IllegalStateException("fixture reached the original assignment only");
        var current = new AtomicBoolean(true);
        try (var ignored = runs.hold(command, () -> { throw exact; }, () -> {
            if (!current.get()) throw new IllegalStateException("original owner expired");
        })) {
            assertThatThrownBy(() -> runs.requireOriginal(command)).isSameAs(exact);
            assertThatThrownBy(() -> runs.requireOriginal(new LanceRecordedPlanningCommand(1, run, "b".repeat(64))))
                    .hasMessageContaining("No exact live");
            assertThatThrownBy(() -> runs.hold(command, () -> { throw exact; }, () -> {}))
                    .hasMessageContaining("capacity");
            current.set(false);
            assertThatThrownBy(() -> runs.requireOriginal(command)).hasMessageContaining("original owner expired");
        }
        assertThatThrownBy(() -> runs.requireOriginal(command)).hasMessageContaining("No exact live");
        try (var ignored = runs.hold(command, () -> { throw exact; }, () -> {})) {
            assertThatThrownBy(() -> runs.requireOriginal(command)).isSameAs(exact);
        }
    }

    @Test
    void listenerCanOnlySelectTheExplicitlyInstalledPlanningRole() {
        assertThatThrownBy(() -> new CoordinatorStageServices(Map.of()).lanceRecordedPlanningEndpoint())
                .hasMessageContaining("No qualified operation");
        var roles = new CoordinatorStageServices(Map.of(LanceRecordedPlanningRuns.class,
                () -> new LanceRecordedPlanningRuns(1)));
        var endpoint = roles.lanceRecordedPlanningEndpoint();
        assertThat(endpoint.path()).isEqualTo(LanceRecordedPlanningExchange.PATH);
        assertThat(endpoint.command()).isEqualTo(LanceRecordedPlanningCommand.class);
    }
}
