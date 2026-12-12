package org.pangrova.coordinator.file.importing;

import org.pangrova.protocol.storage.ExactStagePreparationQualification;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.scheduler.api.enums.HealthState;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Current placement constraints, independent of storage I/O or Native task execution. */
class StagePreparationPolicyTest {
    private static final String BACKEND = Sha256Digests.sha256Hex("managed-root");
    private static final StagePublicationMode MODE = StagePublicationMode.GOVERNED_CONTENT;
    private static final long HEAP = 2L * 1024 * 1024;

    @Test
    void regularSourceUsesActualPolicyAndCleanupStillUsesOnlyItsExistingScopeAndHeap() {
        var source = new StageImportManifest.Source("file.PNG", "original", "", 3);
        var small = worker("a-small", new StagePreparationCapability(MODE, BACKEND, 2, Set.of("image/png")));
        var wrongMime = worker("b-mime", new StagePreparationCapability(MODE, BACKEND, 4, Set.of("text/plain")));
        var wrongScope = worker("a-root", new StagePreparationCapability(MODE, Sha256Digests.sha256Hex("other"),
                8, Set.of("image/png")));
        var good = worker("z-good", new StagePreparationCapability(MODE, BACKEND, 3, Set.of("image/png")));
        var incompatible = List.of(small, wrongMime, wrongScope);
        assertThatThrownBy(() -> StageImportPreparationDispatcher.selectWorker(incompatible, BACKEND,
                MODE, HEAP, source, false)).isInstanceOf(IllegalStateException.class);
        assertThat(StageImportPreparationDispatcher.selectWorker(List.of(small, wrongMime, wrongScope, good),
                BACKEND, MODE, HEAP, source, false)).isEqualTo(good);
        // Previously admitted multipart cleanup must not need the new source's copy policy.
        assertThat(StageImportPreparationDispatcher.selectWorker(incompatible, BACKEND,
                MODE, HEAP, source, true)).isEqualTo(small);
        assertThatThrownBy(() -> StageImportPreparationDispatcher.selectWorker(List.of(wrongScope), BACKEND,
                MODE, HEAP, source, true)).isInstanceOf(IllegalStateException.class);
        assertThat(StageImportManifest.mimeType(source.relativePath())).isEqualTo("image/png");
    }

    @Test
    void signedExactDestinationUsesItsOriginalRegisteredInventoryAndPreparationPolicy() {
        var mode = StagePublicationMode.EXACT_VERSIONED;
        var source = new StageImportManifest.Source("file.PNG", "original", "", 3);
        var worker = worker("file", new StagePreparationCapability(mode, BACKEND, 3, Set.of("image/png")));
        var role = new ExactStagePreparationQualification(BACKEND, Sha256Digests.sha256Hex("fixture"),
                Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
        assertThat(StageImportPreparationDispatcher.selectWorker(List.of(worker), BACKEND, mode, HEAP,
                source, false, Optional.of(role))).isSameAs(worker);
        var otherRole = new ExactStagePreparationQualification(Sha256Digests.sha256Hex("different-root"),
                role.acceptanceEvidenceSha256(), role.nativeInventorySha256());
        assertThatThrownBy(() -> StageImportPreparationDispatcher.selectWorker(List.of(worker), BACKEND, mode, HEAP,
                source, false, Optional.of(otherRole)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Stage manifest differs from the accepted exact FILE destination");
    }

    private static WorkerInfo worker(String name, StagePreparationCapability capability) {
        return new WorkerInfo(name, "worker.test", 8080, 0, 0, HealthState.ACTIVE, MemoryPressure.NONE, 0,
                0, HEAP, Instant.now(), 0, null, 2, null, List.of(), null,
                TestWorkerInfoBuilder.canonicalInventory(), 9443, TestWorkerInfoBuilder.executionIdentity(name),
                null, false, capability);
    }
}
