package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.parser.api.enums.IncrementalStrategy;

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
    void groupedKindsFailClosedWithoutAQualifiedGroupedChangeSetOwner() {
        assertThatCode(() -> MetaMaterializationIntervalRead.requireQualifiedMode(ChangeSetMode.APPEND_ONLY))
                .doesNotThrowAnyException();
        assertThatCode(() -> MetaMaterializationIntervalRead.requireQualifiedMode(ChangeSetMode.PARTITION_REPLACE))
                .doesNotThrowAnyException();
        for (var mode : new ChangeSetMode[]{ChangeSetMode.AFFECTED_KEY, ChangeSetMode.CDC}) {
            assertThatThrownBy(() -> MetaMaterializationIntervalRead.requireQualifiedMode(mode))
                    .isInstanceOfSatisfying(PangrovaException.class, failure -> {
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE);
                        assertThat(failure.getMessage()).contains("grouped change-set");
                        assertThat(failure.getMessage()).contains(mode.name());
                    });
        }
    }
}
