package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeCtasSelectionTest {
    @Test
    void affectedKeysAreReplacementNotAppendRanges() {
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.APPEND_ONLY)).isTrue();
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.PARTITION_REPLACE)).isFalse();
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.AFFECTED_KEY)).isFalse();
        assertThatThrownBy(() -> NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.CDC))
                .hasMessageContaining("qualified execution");
    }
}
