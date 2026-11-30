package org.pangrova.coordinator.query.execution.phase;

import org.junit.jupiter.api.Test;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompilationPhaseSnapshotSelectorTest {
    @Test
    void normalDispatchRetainsTrustedSnapshotAndCannotSubstituteSqlOverride() {
        var trusted = Map.of("lake.raw.source", 42L);
        assertThat(CompilationPhase.mergeSnapshotOverrides(trusted, Map.of())).isEqualTo(trusted);
        assertThat(CompilationPhase.mergeSnapshotOverrides(trusted, trusted)).isEqualTo(trusted);
        assertThatThrownBy(() -> CompilationPhase.mergeSnapshotOverrides(trusted, Map.of("lake.raw.source", 43L)))
                .hasMessageContaining("engine-pinned source");
    }
}
