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
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.scheduler.api.enums.HealthState;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class GeneratedValuesWorkerPlacementTest {
    @Test
    void exactRegisteredOutputAndGrantAreIndependentlyQualified() {
        var original = worker("writer", "incarnation-1", 8443);
        var placement = new GeneratedValuesWorkerPlacement();
        String root = "s3://bucket/generated";
        var authority = authority(root);
        var output = ArtifactWriteBinding.newBuilder().setArtifactType("GENERATED_COLUMN_VALUES")
                .setArtifactId("generated-values-" + "22".repeat(32)).setGeneration("11".repeat(32))
                .setStagingUri(root).setStorageAuthority(authority);
        var request = task("tenant", output, 1024);
        assertThat(placement.matches("tenant", request, original)).isFalse();
        placement.install(new GeneratedValuesWorkerPlacement.Enrollment("tenant", original.workerId(),
                original.workerExecutionIdentity(), Sha256Digests.sha256Hex(original.capabilityInventory()
                        .toByteArray()), 1024, (id, generation) -> authority));
        assertThat(placement.matches("tenant", request, original)).isTrue();
        assertThat(placement.matches("tenant", request, worker("writer", "incarnation-2", 8443))).isFalse();
        assertThat(placement.matches("tenant", request, worker("writer", "incarnation-1", 0))).isFalse();
        assertThat(placement.matches("tenant", task("foreign", output, 1024), original)).isFalse();
        assertThat(placement.matches("tenant", task("tenant", output, 2048), original)).isFalse();
        assertThat(placement.matches("tenant", request.toBuilder().setResourceGrant(request.getResourceGrant()
                .toBuilder().setObjectStoreWriteBytes(2048)).build(), original)).isFalse();
        assertThat(placement.matches("tenant", task("tenant", output.setStorageAuthority(
                authority.toBuilder().setExactRevisionScopeSha256(ByteString.copyFromUtf8("different"))), 1024),
                original)).isFalse();
    }

    @Test
    void localGrantRetainedButUnqualifiedRemoteAndIndexRoleNotBorrowed() {
        var original = worker("writer", "incarnation-1", 8443);
        var placement = new GeneratedValuesWorkerPlacement();
        var output = ArtifactWriteBinding.newBuilder().setArtifactType("GENERATED_COLUMN_VALUES")
                .setStagingUri("file:///tmp/output");
        assertThat(placement.matches("tenant", task("tenant", output, 1024), original)).isTrue();
        assertThat(placement.matches("tenant", task("tenant", output, 0), original)).isFalse();
        for (String location : List.of("s3://bucket/output", "oss://bucket/output", "s3:/bucket/output",
                "file://elsewhere/remote", "relative/path")) {
            assertThat(placement.matches("tenant", task("tenant", output.setStagingUri(location), 1024),
                    original)).isFalse();
        }
        assertThat(placement.matches("tenant", task("tenant", output.setArtifactType("TEXT_INDEX"), 0),
                original)).isTrue();
    }

    private static ArtifactStorageAuthority authority(String root) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("generated").setConnectorProvider("lance")
                .setCatalogIncarnationId("generated-fixture").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32])));
        return ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root).setRequireS3Version(true)
                .setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32])).build();
    }

    private static TaskRequest task(String tenant, ArtifactWriteBinding.Builder output, long bytes) {
        return TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_BUILD)
                .setSecurity(SecurityContext.newBuilder().setTenantId(tenant))
                .setResourceGrant(StageResourceGrant.newBuilder().setObjectStoreWriteBytes(bytes))
                .addOperatorBindings(OperatorBinding.newBuilder().setOutputArtifact(output)
                        .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreWriteBytes(bytes))).build();
    }

    private static WorkerInfo worker(String id, String incarnation, int tlsPort) {
        return new WorkerInfo(id, "localhost", 8080, 9090, 0, HealthState.ACTIVE, MemoryPressure.NONE,
                0, 0, 1024, Instant.now(), 1, null, 2, null, List.of(), null,
                TestWorkerInfoBuilder.canonicalInventory(), tlsPort,
                TestWorkerInfoBuilder.executionIdentity(incarnation));
    }
}
