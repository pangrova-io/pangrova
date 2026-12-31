package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.enums.IncrementalStrategy;
import org.pangrova.parser.syntax.AntlrSqlParser;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaMaterializationIntervalModeTest {
    @Test
    void strategyMappingPreservesAppendPartitionKeyedAndCdcExactly() {
        assertThat(MetaMaterializationSession.intervalMode(null)).isEqualTo(ChangeSetMode.APPEND_ONLY);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.AUTO))
                .isEqualTo(ChangeSetMode.APPEND_ONLY);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.APPEND_ONLY))
                .isEqualTo(ChangeSetMode.APPEND_ONLY);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.PARTITION_REPLACE))
                .isEqualTo(ChangeSetMode.PARTITION_REPLACE);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.AFFECTED_KEY))
                .isEqualTo(ChangeSetMode.AFFECTED_KEY);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.CDC))
                .isEqualTo(ChangeSetMode.CDC);
    }

    @Test
    void groupedKindsRequirePlannedGroupingAndFailClosedWithoutExactEndpointMembership() {
        assertThatCode(() -> MetaMaterializationIntervalRead.requireQualifiedMode(ChangeSetMode.APPEND_ONLY, List.of()))
                .doesNotThrowAnyException();
        assertThatCode(() -> MetaMaterializationIntervalRead.requireQualifiedMode(ChangeSetMode.PARTITION_REPLACE, List.of()))
                .doesNotThrowAnyException();
        // Append and partition replacement never present a grouping selection.
        assertThatThrownBy(() -> MetaMaterializationIntervalRead.requireQualifiedMode(
                ChangeSetMode.APPEND_ONLY, List.of("city"))).isInstanceOf(SecurityException.class);
        assertThatCode(() -> {
            MetaMaterializationIntervalRead.requireInstallableRoles(ChangeSetMode.APPEND_ONLY);
            MetaMaterializationIntervalRead.requireInstallableRoles(ChangeSetMode.PARTITION_REPLACE);
        }).doesNotThrowAnyException();
        for (var mode : List.of(ChangeSetMode.AFFECTED_KEY, ChangeSetMode.CDC)) {
            // A keyed definition without directly exposed grouping columns is refused.
            assertThatThrownBy(() -> MetaMaterializationIntervalRead.requireQualifiedMode(mode, List.of()))
                    .isInstanceOfSatisfying(PangrovaException.class, failure -> {
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE);
                        assertThat(failure.getMessage()).contains("grouping columns");
                        assertThat(failure.getMessage()).contains(mode.name());
                    });
            // A planned selection is admitted up to the exact endpoint proof.
            assertThatCode(() -> MetaMaterializationIntervalRead.requireQualifiedMode(mode, List.of("city")))
                    .doesNotThrowAnyException();
            // A keyed preparation needs a grouped owner it can present before
            // signing, and the installed planner has none.
            assertThatThrownBy(() -> MetaMaterializationIntervalRead.requirePreparableMode(mode))
                    .isInstanceOfSatisfying(PangrovaException.class, failure -> {
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE);
                        assertThat(failure.getMessage()).contains("grouped membership owner before preparation");
                        assertThat(failure.getMessage()).contains(mode.name());
                    });
            // The installed two-role planner has no keyed base-copy predicate.
            assertThatThrownBy(() -> MetaMaterializationIntervalRead.requireInstallableRoles(mode))
                    .isInstanceOfSatisfying(PangrovaException.class, failure -> {
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE);
                        assertThat(failure.getMessage()).contains("base-copy");
                        assertThat(failure.getMessage()).contains(mode.name());
                    });
        }
        assertThatCode(() -> {
            MetaMaterializationIntervalRead.requirePreparableMode(ChangeSetMode.APPEND_ONLY);
            MetaMaterializationIntervalRead.requirePreparableMode(ChangeSetMode.PARTITION_REPLACE);
        }).doesNotThrowAnyException();
    }

    @Test
    void groupingSelectionComesOnlyFromDirectlyExposedGroupByColumns() {
        var parser = new AntlrSqlParser();
        assertThat(MetaMaterializationIntervalRead.groupingColumns((Query) parser.parse(
                "SELECT city, count(*) AS n FROM raw.events GROUP BY city"))).containsExactly("city");
        assertThat(MetaMaterializationIntervalRead.groupingColumns((Query) parser.parse(
                "SELECT city, region FROM raw.events GROUP BY city, region"))).containsExactly("city", "region");
        assertThat(MetaMaterializationIntervalRead.groupingColumns(
                (Query) parser.parse("SELECT id FROM raw.events"))).isEmpty();
        assertThat(MetaMaterializationIntervalRead.groupingColumns((Query) parser.parse(
                "SELECT city FROM raw.events GROUP BY city HAVING count(*) > 1"))).isEmpty();
        assertThat(MetaMaterializationIntervalRead.groupingColumns((Query) parser.parse(
                "SELECT city FROM raw.events GROUP BY rollup(city)"))).isEmpty();
    }
}
