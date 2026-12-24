package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.QualifiedGeneratedValueOutput;
import org.pangrova.protocol.v2.TaskKind;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeGeneratedValueWriteTaskContractTest {
    private static final String TENANT = "tenant";
    private static final WorkerExecutionIdentity WORKER = new WorkerExecutionIdentity(
            "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");
    private static final long WRITE_BYTES = 1024;
    private static final String GENERATION = "11".repeat(32);
    private static final String ARTIFACT = "generated-values-" + "22".repeat(32);

    @Test
    void onlyExactOriginalGeneratedTaskMayProjectItsVersionedWriteRole() {
        var builder = CanonicalTaskRequestTestFixture.builder("task", "job", TaskKind.TASK_KIND_BACKGROUND_BUILD,
                new byte[] {1});
        var output = output(builder.getAttempt().getFencingToken());
        builder.setAttempt(builder.getAttempt().toBuilder().setWorkerExecutionIdentity(WORKER.toProto()))
                .setResourceGrant(builder.getResourceGrant().toBuilder().setObjectStoreWriteBytes(WRITE_BYTES))
                .addOperatorBindings(OperatorBinding.newBuilder().setPlanNodeId("generated")
                        .setCapability(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef()).setOutputArtifact(output)
                        .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreWriteBytes(WRITE_BYTES)));
        var task = builder.build();
        var accepted = NativeGeneratedValueWriteTaskContract.requireOriginal(
                task, TENANT, WORKER, output.getStorageAuthority(), WRITE_BYTES);
        assertThat(accepted.output()).isEqualTo(output);
        assertThat(accepted.taskSha256()).isEqualTo(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(task)));
        assertThatThrownBy(() -> NativeGeneratedValueWriteTaskContract.requireOriginal(
                task, TENANT, WORKER, output.getStorageAuthority(), WRITE_BYTES + 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeGeneratedValueWriteTaskContract.requireOriginal(
                task, "foreign", WORKER, output.getStorageAuthority(), WRITE_BYTES))
                .isInstanceOf(IllegalArgumentException.class);
        var forged = task.toBuilder().addWorkerLocalStorageBindings(ObjectStoreExecutionBinding.newBuilder()
                .setQualifiedGeneratedValueOutput(QualifiedGeneratedValueOutput.newBuilder()
                        .setTaskSha256(accepted.taskSha256()).setScopeSha256(output.getStorageAuthority()
                                .getExactRevisionScopeSha256()).setObjectStoreWriteBytes(WRITE_BYTES))).build();
        assertThatThrownBy(() -> NativeGeneratedValueWriteTaskContract.requireOriginal(
                forged, TENANT, WORKER, output.getStorageAuthority(), WRITE_BYTES)).isInstanceOf(IllegalArgumentException.class);
    }

    private static ArtifactWriteBinding output(long fence) {
        String root = "s3://bucket/v2/tenants/" + Sha256Digests.sha256Hex(TENANT).substring(0, 32)
                + "/artifacts/" + ARTIFACT + "/generation-" + GENERATION;
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri(root)
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("artifacts")
                        .setConnectorProvider("generated-output").setCatalogIncarnationId("deployment")
                        .setCatalogRevision(1).setConfigurationFingerprint(Checksum.newBuilder()
                                .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                                .setDigest(ByteString.copyFrom(new byte[32]))))
                .setRequireS3Version(true).setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32])).build();
        var original = ArtifactWriteBinding.newBuilder().setArtifactId(ARTIFACT).setArtifactType("GENERATED_COLUMN_VALUES")
                .setGeneration(GENERATION).setSourceId("table").setSourceSnapshot("42").setStagingUri(root)
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD).build();
        return GeneratedValueOutputStorageContract.freezeOriginalTemplate(TENANT, authority, original).toBuilder()
                .setWorkUnitId("page").setPublicationFencingToken(fence).setIdempotencyKey("attempt")
                .setWorkKind(ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP).addExpectedSourceObjectIds("source").build();
    }
}
