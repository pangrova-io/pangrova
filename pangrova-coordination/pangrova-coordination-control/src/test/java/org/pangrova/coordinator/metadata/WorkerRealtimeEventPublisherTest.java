package org.pangrova.coordinator.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.v2.LanceRealtimeMergedBase;
import org.pangrova.scheduler.api.enums.HealthState;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerRealtimeEventPublisherTest {
    @Test
    void proofsBindThePresenceAndProviderVersionsOfTheAcceptedBase() {
        var builder = LanceRealtimeMergedBase.newBuilder();
        builder.getDataBuilder().setRelativePath("data/original.lance").getRevisionBuilder().setVersionId("v1");
        builder.getManifestBuilder().setRelativePath("original.manifest").getRevisionBuilder().setVersionId("v1");
        var original = Optional.of(builder.build());
        WorkerRealtimeEventPublisher.requireSameBase(original, true, builder.build());
        assertThatThrownBy(() -> WorkerRealtimeEventPublisher.requireSameBase(original, false, builder.build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerRealtimeEventPublisher.requireSameBase(Optional.empty(), true, builder.build()))
                .isInstanceOf(IllegalArgumentException.class);
        builder.getDataBuilder().getRevisionBuilder().setVersionId("replaced");
        assertThatThrownBy(() -> WorkerRealtimeEventPublisher.requireSameBase(original, true, builder.build()))
                .isInstanceOf(IllegalArgumentException.class);
        builder.getDataBuilder().getRevisionBuilder().setVersionId("v1");
        builder.getManifestBuilder().getRevisionBuilder().setVersionId("replaced");
        assertThatThrownBy(() -> WorkerRealtimeEventPublisher.requireSameBase(original, true, builder.build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void missingCdcWorkersDeferRecoveryWhileMismatchedNativeArtifactsRemainUnqualified() {
        var inventory = TestWorkerInfoBuilder.canonicalInventory();
        var worker = new WorkerInfo("cdc", "host", 8080, 9090, 0, HealthState.ACTIVE, MemoryPressure.NONE,
                0.0, 0, 1L << 30, Instant.now(), 1.0, null, 2, null, List.of(), null,
                inventory, 0, TestWorkerInfoBuilder.executionIdentity("cdc"), null, true);
        var general = TestWorkerInfoBuilder.active("general", "host", 8081, 9091);
        var release = new WorkerRealtimeEventPublisher.Qualification(
                "a".repeat(64), "b".repeat(64), Sha256Digests.sha256Hex(inventory.toByteArray()));
        assertThatThrownBy(() -> release.qualified(List.of()))
                .isInstanceOf(NativeDatasetWorkerUnavailableException.class);
        assertThatThrownBy(() -> release.qualified(List.of(general, worker.withHealthState(HealthState.SUSPECT))))
                .isInstanceOf(NativeDatasetWorkerUnavailableException.class);
        assertThat(release.qualified(List.of(general, worker))).isTrue();
        var different = new WorkerRealtimeEventPublisher.Qualification(
                "a".repeat(64), "b".repeat(64), "c".repeat(64));
        assertThat(different.qualified(List.of(worker))).isFalse();
    }
}
