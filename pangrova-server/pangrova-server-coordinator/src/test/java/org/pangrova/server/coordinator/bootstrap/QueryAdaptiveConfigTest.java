package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Adaptive execution must be switchable so results can be compared against a no-optimization baseline. */
class QueryAdaptiveConfigTest {

    @Test
    void adaptiveExecutionIsEnabledByDefault() {
        assertThat(CoordinatorBootstrapConfig.QueryConfig.defaults().adaptiveQueryEnabled()).isTrue();
        assertThat(new CoordinatorBootstrapConfig.QueryConfig(300, 10, 0).adaptiveQueryEnabled()).isTrue();
        assertThat(new CoordinatorBootstrapConfig.QueryConfig(300, 10, 0, 600, 60).adaptiveQueryEnabled())
                .isTrue();
    }

    @Test
    void adaptiveExecutionCanBeDisabled() {
        var disabled = new CoordinatorBootstrapConfig.QueryConfig(300, 10, 0, 600, 60,
                org.pangrova.scheduler.api.resource.SpillBudget.DISABLED, 3, "load-balanced", false);
        assertThat(disabled.adaptiveQueryEnabled()).isFalse();
    }
}
