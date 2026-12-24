package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.TaskKind;

import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeGeneratedValuesReadTaskContractTest {
    private static final WorkerExecutionIdentity WORKER = new WorkerExecutionIdentity(
            "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");
    private static final String SHA = "11".repeat(32);
    private static final ByteString DIGEST = ByteString.copyFrom(HexFormat.of().parseHex(SHA));

    @Test
    void originalReadOwnsExactPartitionBytesAndBackgroundNeedsDistinctCapability() {
        var artifact = artifact();
        var authority = artifact.getOriginalGeneratedValuesStorage();
        var ordinary = task(artifact, TaskKind.TASK_KIND_READ, false);
        var marker = NativeGeneratedValuesReadTaskContract.requireOriginal(
                ordinary, "tenant", "overlay", WORKER, authority, 512);
        assertThat(marker.getExactObjectReadBytes()).isEqualTo(200);
        assertThat(marker.getScopeSha256()).isEqualTo(DIGEST);
        assertThat(marker.getTaskSha256()).isEqualTo(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(ordinary)));
        assertThatThrownBy(() -> NativeGeneratedValuesReadTaskContract.requireOriginal(
                ordinary, "tenant", "overlay", WORKER, authority, 199)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeGeneratedValuesReadTaskContract.requireOriginal(
                ordinary, "foreign", "overlay", WORKER, authority, 512)).isInstanceOf(IllegalArgumentException.class);
        var forged = ordinary.toBuilder().addWorkerLocalStorageBindings(ObjectStoreExecutionBinding.newBuilder()
                .addQualifiedGeneratedValuesReads(marker)).build();
        assertThatThrownBy(() -> NativeGeneratedValuesReadTaskContract.requireOriginal(
                forged, "tenant", "overlay", WORKER, authority, 512)).isInstanceOf(IllegalArgumentException.class);
        var oldBackground = task(artifact, TaskKind.TASK_KIND_BACKGROUND_BUILD, false);
        assertThatThrownBy(() -> NativeGeneratedValuesReadTaskContract.requireOriginal(
                oldBackground, "tenant", "overlay", WORKER, authority, 512))
                .isInstanceOf(IllegalArgumentException.class);
        var currentBackground = task(artifact, TaskKind.TASK_KIND_BACKGROUND_BUILD, true);
        assertThat(NativeGeneratedValuesReadTaskContract.requireOriginal(
                currentBackground, "tenant", "overlay", WORKER, authority, 512).getExactObjectReadBytes())
                .isEqualTo(200);
        assertThat(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef().getSignatureSha256())
                .isEqualTo(ByteString.copyFrom(HexFormat.of().parseHex(
                        "b4c7b1d67f0c378ccedd641db9ce162458ea65ce838bddd1b71e6501e042228a")));
    }

    @Test
    void oneRoleChargesDistinctObjectsAcrossOverlayNodesButReusesIdenticalExactObjects() {
        var first = artifact();
        var second = artifact("44");
        var budget = new NativeGeneratedValuesReadTaskContract.TaskReadBudget();
        assertThat(budget.add(first, first.getOriginalGeneratedValuesStorage(), 256).bytes()).isEqualTo(200);
        assertThat(budget.add(first, first.getOriginalGeneratedValuesStorage(), 256).bytes()).isEqualTo(200);
        assertThatThrownBy(() -> budget.add(second, second.getOriginalGeneratedValuesStorage(), 256))
                .isInstanceOf(IllegalArgumentException.class);
        var original = task(first, TaskKind.TASK_KIND_READ, false);
        var multiple = original.toBuilder().addOperatorBindings(original.getOperatorBindings(0).toBuilder()
                .setPlanNodeId("second").setArtifacts(0, second)).build();
        assertThatThrownBy(() -> NativeGeneratedValuesReadTaskContract.requireOriginal(
                multiple, "tenant", "overlay", WORKER, first.getOriginalGeneratedValuesStorage(), 400))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static org.pangrova.protocol.v2.TaskRequest task(ArtifactBinding artifact, TaskKind kind, boolean background) {
        var builder = CanonicalTaskRequestTestFixture.builder("task", "job", kind, new byte[]{1});
        builder.setAttempt(builder.getAttempt().toBuilder().setWorkerExecutionIdentity(WORKER.toProto()))
                .setResourceGrant(builder.getResourceGrant().toBuilder().setObjectStoreReadBytes(200).setFillKeys(1))
                .addOperatorBindings(OperatorBinding.newBuilder().setPlanNodeId("overlay")
                        .setCapability(background ? BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef()
                                : BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef()).addArtifacts(artifact)
                        .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreReadBytes(200).setFillKeys(1)));
        return builder.build();
    }

    private static ArtifactBinding artifact() {
        return artifact("22");
    }

    private static ArtifactBinding artifact(String identity) {
        String id = "generated-values-" + identity.repeat(32);
        String relative = "v2/tenants/" + Sha256Digests.sha256Hex("tenant").substring(0, 32)
                + "/artifacts/" + id + "/generation-" + SHA;
        String root = "s3://bucket/" + relative;
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri(root).setRequireS3Version(true)
                .setExactRevisionScopeSha256(DIGEST).setCatalog(CatalogExecutionBinding.newBuilder()
                        .setCatalogName("generated").setConnectorProvider("lance").setCatalogIncarnationId("original")
                        .setCatalogRevision(1).setConfigurationFingerprint(checksum()));
        var original = ArtifactBinding.newBuilder().setArtifactId(id).setGeneration(SHA)
                .setArtifactType("GENERATED_COLUMN_VALUES").setSourceId("source").setSourceSnapshot("snapshot")
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setOriginalGeneratedValuesStorage(authority)
                .addSplitObjects(object(root, relative, "GENERATED_VALUES", 0))
                .addSplitObjects(object(root, relative, "ROW_LOCATORS", 1));
        return PublishedGenerationBindingChecksum.sign(original.build());
    }

    private static ArtifactObject object(String root, String relative, String role, int ordinal) {
        String suffix = "/attempt-" + "33".repeat(32) + "/" + role + "-" + SHA + ".bin";
        return ArtifactObject.newBuilder().setObjectId(role).setOpaqueUri(root + suffix).setObjectRole(role)
                .setSourceObjectId("source-object").setOrdinal(ordinal).setRowCount(1).setSizeBytes(100)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT).setChecksum(checksum())
                .setS3VersionId("original").setExactRevision(ExactObjectRevisionRef.newBuilder()
                        .setProvider(ExactObjectRevisionRef.Provider.PROVIDER_S3).setVersionId("original")
                        .setScopeSha256(DIGEST).setObjectKey(relative + suffix).setSizeBytes(100)).build();
    }

    private static Checksum checksum() {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(DIGEST).build();
    }
}
