package org.pangrova.coordinator.materialization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.parser.api.enums.IncrementalStrategy;

class DynamicTableRefreshModeMappingTest {

    @Test
    void absentModeKeepsFullRefresh() {
        assertThat(MaterializationRefreshSelection.from(Optional.empty(), Optional.empty()))
                .isEqualTo(new MaterializationRefreshSelection(RefreshMode.FULL, Optional.empty()));
    }

    @Test
    void snapshotModeMapsToFull() {
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.SNAPSHOT, Optional.empty()).mode())
                .isEqualTo(RefreshMode.FULL);
    }

    @Test
    void autoModeMapsToIncremental() {
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.AUTO, Optional.empty()))
                .isEqualTo(new MaterializationRefreshSelection(RefreshMode.INCREMENTAL, Optional.empty()));
    }

    @Test
    void fullAndIncrementalModesMapDirectly() {
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.FULL, Optional.empty()).mode())
                .isEqualTo(RefreshMode.FULL);
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.INCREMENTAL, Optional.empty()).mode())
                .isEqualTo(RefreshMode.INCREMENTAL);
    }

    @Test
    void absentStrategyMeansAutomaticSelection() {
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.INCREMENTAL, Optional.empty()).strategy())
                .isEmpty();
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.INCREMENTAL,
                Optional.of(IncrementalStrategy.AUTO)).strategy()).isEmpty();
    }

    @Test
    void pinnedStrategiesMapToKernelStrategies() {
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.INCREMENTAL,
                Optional.of(IncrementalStrategy.APPEND_ONLY)).strategy()).contains(StrategyId.APPEND_ONLY);
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.INCREMENTAL,
                Optional.of(IncrementalStrategy.PARTITION_REPLACE)).strategy()).contains(StrategyId.PARTITION_REPLACE);
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.INCREMENTAL,
                Optional.of(IncrementalStrategy.AFFECTED_KEY)).strategy()).contains(StrategyId.AFFECTED_KEY);
        assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.INCREMENTAL,
                Optional.of(IncrementalStrategy.CDC)).strategy()).contains(StrategyId.CDC);
    }

    @Test
    void cdcModePinsCdcStrategyEvenWithoutExplicitStrategy() {
        for (Optional<IncrementalStrategy> requested : List.of(Optional.<IncrementalStrategy>empty(),
                Optional.of(IncrementalStrategy.AUTO), Optional.of(IncrementalStrategy.CDC))) {
            assertThat(selection(org.pangrova.parser.api.enums.RefreshMode.CDC, requested))
                    .isEqualTo(new MaterializationRefreshSelection(RefreshMode.INCREMENTAL,
                            Optional.of(StrategyId.CDC)));
        }
    }

    @Test
    void cdcModeRejectsContradictoryRefreshStrategy() {
        for (IncrementalStrategy requested : List.of(IncrementalStrategy.APPEND_ONLY,
                IncrementalStrategy.PARTITION_REPLACE, IncrementalStrategy.AFFECTED_KEY)) {
            assertThatThrownBy(() -> selection(org.pangrova.parser.api.enums.RefreshMode.CDC,
                    Optional.of(requested))).isInstanceOf(MaterializationException.class)
                    .hasMessageContaining("REFRESH_MODE = CDC requires INCREMENTAL_STRATEGY = CDC");
        }
    }

    private static MaterializationRefreshSelection selection(org.pangrova.parser.api.enums.RefreshMode mode,
            Optional<IncrementalStrategy> strategy) {
        return MaterializationRefreshSelection.from(Optional.of(mode), strategy);
    }
}
