package org.pangrova.coordinator.scheduler.placement;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.scheduler.api.enums.HealthState;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class NativeIndexWorkerPlacementTest {
    @Test
    void exactIndexWriterMustMatchTheRegisteredIncarnationAndQualifiedStorage() {
        var original = worker("writer", "initial-incarnation", 8443);
        var roster = new NativeIndexWorkerPlacement();
        var output = ArtifactWriteBinding.newBuilder().setArtifactType("TEXT_INDEX").setStagingUri("s3://bucket/index");
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("index").setConnectorProvider("lance")
                .setCatalogIncarnationId("index-fixture").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32])));
        var storage = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(output.getStagingUri())
                .setRequireS3Version(true).setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32]));
        var request = task("tenant", output.setStorageAuthority(storage));
        assertThat(roster.matches("tenant", request, original)).isFalse();
        roster.install("tenant", Set.of(new NativeIndexWorkerPlacement.Enrollment(
                original.workerId(), original.workerExecutionIdentity(),
                Sha256Digests.sha256Hex(original.capabilityInventory().toByteArray()))));
        assertThat(roster.matches("tenant", request, original)).isTrue();
        assertThat(roster.matches("tenant", request, worker("writer", "another-incarnation", 8443))).isFalse();
        assertThat(roster.matches("tenant", request, worker("writer", "initial-incarnation", 0))).isFalse();
        assertThat(roster.matches("tenant", task("other", output), original)).isFalse();
        var unversioned = task("tenant", output.setStorageAuthority(storage.clearExactRevisionScopeSha256()));
        assertThat(roster.matches("tenant", unversioned, original)).isFalse();
        assertThat(roster.matches("tenant", task("tenant", output.setArtifactType("GENERATED_VALUE")), original))
                .isTrue();
    }

    private static TaskRequest task(String tenant, ArtifactWriteBinding.Builder output) {
        return TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_BUILD)
                .setSecurity(SecurityContext.newBuilder().setTenantId(tenant))
                .addOperatorBindings(OperatorBinding.newBuilder().setOutputArtifact(output)).build();
    }

    private static WorkerInfo worker(String id, String incarnation, int tlsPort) {
        return new WorkerInfo(id, "localhost", 8080, 9090, 0, HealthState.ACTIVE, MemoryPressure.NONE,
                0, 0, 1024, Instant.now(), 1, null, 2, null, List.of(), null,
                TestWorkerInfoBuilder.canonicalInventory(), tlsPort,
                TestWorkerInfoBuilder.executionIdentity(incarnation));
    }
}
