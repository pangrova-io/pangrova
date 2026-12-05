package org.pangrova.connector.iceberg.write;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** An over-limit compaction scope must be refused before any staging output exists. */
class IcebergCompactionScopeCeilingTest {

    @Test
    void scopeAtTheCeilingIsAccepted() {
        IcebergCompactionExecutor.requireWithinCommitCeiling(
                IcebergCompactionExecutor.MAX_COMPACTION_SOURCE_FILES);
        IcebergCompactionExecutor.requireWithinCommitCeiling(0);
    }

    @Test
    void scopeBeyondTheCeilingIsRefusedWithTheMeasuredBound() {
        assertThatThrownBy(() -> IcebergCompactionExecutor.requireWithinCommitCeiling(
                IcebergCompactionExecutor.MAX_COMPACTION_SOURCE_FILES + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds the measured single-commit ceiling")
                .hasMessageContaining(Integer.toString(
                        IcebergCompactionExecutor.MAX_COMPACTION_SOURCE_FILES));
    }
}
