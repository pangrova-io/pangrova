package org.pangrova.coordinator.scheduler.placement;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.scheduler.api.enums.HealthState;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class GeneratedValuesReadWorkerPlacementTest {
    private static final String SHA = "11".repeat(32);
    private static final ByteString DIGEST = ByteString.copyFrom(HexFormat.of().parseHex(SHA));

    @Test
    void remoteReaderUsesExactOriginalRegisteredScopeAndPartitionBudget() {
        var worker = worker("reader", "first", 8443);
        var placement = new GeneratedValuesReadWorkerPlacement();
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri("s3://bucket/generated")
                .setRequireS3Version(true).setExactRevisionScopeSha256(DIGEST)
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("generated")
                        .setConnectorProvider("lance").setCatalogIncarnationId("original").setCatalogRevision(1)
                        .setConfigurationFingerprint(checksum())).build();
        var artifact = PublishedGenerationBindingChecksum.sign(ArtifactBinding.newBuilder()
                .setArtifactType("GENERATED_COLUMN_VALUES").setArtifactId("generated-values-" + "22".repeat(32))
                .setGeneration("33".repeat(32)).setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setOriginalGeneratedValuesStorage(authority).addSplitObjects(object("GENERATED_VALUES", 0))
                .addSplitObjects(object("ROW_LOCATORS", 1)).build());
        var operator = OperatorBinding.newBuilder().setPlanNodeId("read")
                .setCapability(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef()).addArtifacts(artifact)
                .setResources(OperatorResourceRequirement.newBuilder().setFillKeys(1).setObjectStoreReadBytes(200))
                .build();
        assertThat(placement.matches("tenant", List.of(operator), worker)).isFalse();
        placement.install(new GeneratedValuesReadWorkerPlacement.Enrollment("tenant", "reader",
                worker.workerExecutionIdentity(), Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()),
                256, (id, generation) -> authority));
        assertThat(placement.matches("tenant", List.of(operator), worker)).isTrue();
        var same = operator.toBuilder().setPlanNodeId("same").build();
        assertThat(placement.matches("tenant", List.of(operator, same), worker)).isTrue();
        var independent = PublishedGenerationBindingChecksum.sign(artifact.toBuilder().clearBindingChecksum()
                .setArtifactId("generated-values-" + "55".repeat(32)).clearSplitObjects()
                .addSplitObjects(object("GENERATED_VALUES", 0, "66"))
                .addSplitObjects(object("ROW_LOCATORS", 1, "66")).build());
        var second = same.toBuilder().setArtifacts(0, independent).build();
        assertThat(placement.matches("tenant", List.of(operator, second), worker)).isFalse();
        assertThat(placement.matches("foreign", List.of(operator), worker)).isFalse();
        assertThat(placement.matches("tenant", List.of(operator), worker("reader", "second", 8443))).isFalse();
        assertThat(placement.matches("tenant", List.of(operator), worker("reader", "first", 0))).isFalse();
        var wrongGrant = operator.toBuilder().setResources(operator.getResources().toBuilder()
                .setObjectStoreReadBytes(201)).build();
        assertThat(placement.matches("tenant", List.of(wrongGrant), worker)).isFalse();
        var other = PublishedGenerationBindingChecksum.sign(artifact.toBuilder().clearBindingChecksum()
                .setOriginalGeneratedValuesStorage(authority.toBuilder().setRootUri("s3://bucket/other")).build());
        assertThat(placement.matches("tenant", List.of(operator.toBuilder().setArtifacts(0, other).build()), worker))
                .isFalse();
    }

    private static ArtifactObject object(String role, int ordinal) {
        return object(role, ordinal, "44");
    }

    private static ArtifactObject object(String role, int ordinal, String attempt) {
        String key = "generated/attempt-" + attempt.repeat(32) + "/" + role + "-" + SHA + ".bin";
        return ArtifactObject.newBuilder().setObjectId(role).setOpaqueUri("s3://bucket/" + key)
                .setObjectRole(role).setSourceObjectId("source-object").setOrdinal(ordinal).setRowCount(1)
                .setSizeBytes(100).setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT)
                .setChecksum(checksum()).setS3VersionId("original")
                .setExactRevision(ExactObjectRevisionRef.newBuilder()
                        .setProvider(ExactObjectRevisionRef.Provider.PROVIDER_S3).setScopeSha256(DIGEST).setObjectKey(key).setVersionId("original").setSizeBytes(100)).build();
    }

    private static Checksum checksum() {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(DIGEST).build();
    }

    private static WorkerInfo worker(String id, String incarnation, int tlsPort) {
        return new WorkerInfo(id, "localhost", 8080, 9090, 0, HealthState.ACTIVE, MemoryPressure.NONE,
                0, 0, 1024, Instant.now(), 1, null, 2, null, List.of(), null,
                TestWorkerInfoBuilder.canonicalInventory(), tlsPort,
                TestWorkerInfoBuilder.executionIdentity(incarnation));
    }
}
