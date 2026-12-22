package org.pangrova.worker.bootstrap.ownership;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.worker.catalog.CatalogLanceFinalizationOwner;
import org.pangrova.worker.catalog.LanceFinalizationSpillSettings;

import java.nio.file.Path;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerLanceFinalizationDeploymentTest {
    @TempDir
    Path directory;

    @Test
    void indexedProducerRequiresItsOwnBoundedVolume() {
        var role = qualification(LanceFinalizationRole.PRODUCER, true);
        assertThatThrownBy(() -> configure(role, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dedicated local spill");
        assertThatThrownBy(() -> new LanceFinalizationSpillSettings(Path.of("relative"), 1024))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceFinalizationSpillSettings(directory, Long.MAX_VALUE))
                .isInstanceOf(IllegalArgumentException.class);
        var spill = new LanceFinalizationSpillSettings(directory, 1024);
        assertThat(configure(role, Optional.of(spill)).indexedSpill()).contains(spill);
    }

    @Test
    void indexedObserverAndOrdinaryRolesDoNotAcquireTheProducerVolume() {
        var spill = new LanceFinalizationSpillSettings(directory, 1024);
        for (var role : new LanceFinalizationQualification[]{
                qualification(LanceFinalizationRole.OBSERVER, true),
                qualification(LanceFinalizationRole.PRODUCER, false),
                qualification(LanceFinalizationRole.OBSERVER, false)}) {
            assertThat(configure(role, Optional.empty()).indexedSpill()).isEmpty();
            assertThatThrownBy(() -> configure(role, Optional.of(spill)))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("indexed Lance producer");
        }
    }

    private static WorkerLanceFinalizationDeployment configure(LanceFinalizationQualification role,
            Optional<LanceFinalizationSpillSettings> spill) {
        CatalogLanceFinalizationOwner.OriginalResolver unused = (certificate, command) -> {
            throw new AssertionError("Role construction must not open an execution");
        };
        return new WorkerLanceFinalizationDeployment(role, unused, 1, spill);
    }

    private static LanceFinalizationQualification qualification(LanceFinalizationRole role, boolean indexed) {
        return new LanceFinalizationQualification(role, "a".repeat(64), "b".repeat(64), StorageType.S3, indexed);
    }
}
