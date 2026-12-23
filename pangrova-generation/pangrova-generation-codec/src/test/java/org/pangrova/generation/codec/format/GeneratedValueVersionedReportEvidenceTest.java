package org.pangrova.generation.codec.format;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.net.URI;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedValueVersionedReportEvidenceTest {
    private static final String TENANT = "tenant";
    private static final String GENERATION = "11".repeat(32);
    private static final String ARTIFACT = "generated-values-" + "22".repeat(32);
    private static final String SCOPE = "aa".repeat(32);
    private static final String PAGE = "source-page";
    private static final long FENCE = 8;
    private static final GenerationExecutionOwner OWNER = new GenerationExecutionOwner("owner", "incarnation", 5);
    private static final GenerationArtifactReportEvidence.Identity IDENTITY =
            new GenerationArtifactReportEvidence.Identity("execution", PAGE, GENERATION, "table", "snapshot",
                    FENCE, 7, OWNER);

    @Test
    void originalReportReplayRetainsBothTypedProviderVersionsAndRejectsNewScopeOrLatestKey() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var target = template(provider);
            var values = receipt(target, provider, "GENERATED_VALUES", 0, "v-old");
            var locators = receipt(target, provider, "ROW_LOCATORS", 1, "v-locator");
            byte[] bytes = report(values, locators);
            var original = stage(target);
            var verified = verify(bytes, original);
            assertThat(verified.outputs()).allMatch(output -> output.exactRevision().isPresent());
            assertThat(verified.outputs().get(0).exactRevision().orElseThrow().versionId()).isEqualTo("v-old");
            verified.requirePageCoordinates(3, 9, 1);
            var direct = GenerationArtifactReportEvidence.projectStoredGeneratedOutputs(ARTIFACT,
                    "GENERATED_COLUMN_VALUES", GENERATION, "table", "snapshot", original,
                    work(values, locators));
            verified.requireOutputProjection(direct);
            var latest = values.toBuilder().clearExactRevision().clearS3VersionId().build();
            assertThatThrownBy(() -> verify(report(latest, locators), original)).hasMessageContaining("versioned");
            assertThatThrownBy(() -> verify(bytes, stage(target.toBuilder().clearStorageAuthority().build())))
                    .hasMessageContaining("cannot acquire provider authority");
            var foreign = values.toBuilder().setExactRevision(values.getExactRevision().toBuilder()
                    .setScopeSha256(ByteString.copyFrom(new byte[32]))).build();
            assertThatThrownBy(() -> verify(report(foreign, locators), original)).hasMessageContaining("storage authority");
            assertThatThrownBy(() -> verify(report(values), original)).hasMessageContaining("two physical");
        }
    }

    @Test
    void legacyGeneratedReportRetainsOriginalUnversionedProjectionWithoutGrantingVersions() {
        var old = template(StorageType.S3).toBuilder().clearStorageAuthority().build();
        var values = receipt(old, StorageType.S3, "GENERATED_VALUES", 0, "v-old")
                .toBuilder().clearExactRevision().clearS3VersionId().build();
        var locators = receipt(old, StorageType.S3, "ROW_LOCATORS", 1, "v-locator")
                .toBuilder().clearExactRevision().clearS3VersionId().build();
        var result = verify(report(values, locators), stage(old));
        assertThat(result.outputs()).allMatch(output -> output.exactRevision().isEmpty());
    }

    private static GenerationArtifactReportEvidence.VerifiedReport verify(byte[] bytes, byte[] original) {
        return GenerationArtifactReportEvidence.verifyStoredGeneratedOutput(bytes, Sha256Digests.sha256Hex(bytes),
                IDENTITY, ARTIFACT, "GENERATED_COLUMN_VALUES", original);
    }

    private static byte[] stage(ArtifactWriteBinding output) {
        return OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder().setOutputArtifact(output))
                .build().toByteArray();
    }

    private static byte[] report(ArtifactObject... objects) {
        return TaskReport.newBuilder().setState(TaskState.TASK_STATE_FINISHED)
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId("execution").setStageId(3)
                        .setPartitionId(9).setAttemptId(1).setFencingToken(FENCE).setControlEpoch(7)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(OWNER.ownerId())
                                .setOwnerIncarnation(OWNER.ownerIncarnation()).setFencingToken(OWNER.fencingToken())))
                .setArtifactWork(work(objects)).build().toByteArray();
    }

    private static ArtifactWorkReport work(ArtifactObject... objects) {
        var work = ArtifactWorkReport.newBuilder().setJobId("execution").setPageId(PAGE)
                .setSourceId("table").setSourceSnapshot("snapshot").setStagingGeneration(GENERATION)
                .setFencingToken(FENCE).addAllOutputs(List.of(objects));
        return work.setReportChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(Sha256Digests.sha256().digest(work.build().toByteArray())))).build();
    }

    private static ArtifactWriteBinding template(StorageType provider) {
        String prefix = provider == StorageType.S3 ? "s3://" : "oss://";
        String root = prefix + "bucket/v2/tenants/" + Sha256Digests.sha256Hex(TENANT).substring(0, 32)
                + "/artifacts/" + ARTIFACT + "/generation-" + GENERATION;
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri(root)
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("artifacts")
                        .setConnectorProvider("generated-output").setCatalogIncarnationId("deployment")
                        .setCatalogRevision(1).setConfigurationFingerprint(digest()))
                .setExactRevisionScopeSha256(ByteString.copyFrom(java.util.HexFormat.of().parseHex(SCOPE)))
                .setRequireS3Version(provider == StorageType.S3);
        if (provider == StorageType.OSS) authority.setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        var original = ArtifactWriteBinding.newBuilder().setArtifactId(ARTIFACT).setArtifactType("GENERATED_COLUMN_VALUES")
                .setGeneration(GENERATION).setSourceId("table").setSourceSnapshot("snapshot").setStagingUri(root)
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD).build();
        return GeneratedValueOutputStorageContract.freezeOriginalTemplate(TENANT, authority.build(), original);
    }

    private static ArtifactObject receipt(ArtifactWriteBinding target, StorageType provider, String role, int ordinal,
            String version) {
        String keyUri = target.getStagingUri() + "/attempt-" + Sha256Digests.sha256Hex(PAGE + ":" + FENCE)
                + "/" + role + "-" + "00".repeat(32) + ".bin";
        var revision = new ExactObjectRevision(provider, SCOPE, URI.create(keyUri).getPath().substring(1), version, 100);
        return ArtifactObject.newBuilder().setObjectId(role).setOpaqueUri(keyUri).setObjectRole(role)
                .setOrdinal(ordinal).setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT)
                .setSourceObjectId("source-file").setRowCount(3).setSizeBytes(100).setChecksum(digest())
                .setS3VersionId(provider == StorageType.S3 ? version : "")
                .setExactRevision(ObjectRevisionCodec.encode(revision)).build();
    }

    private static Checksum digest() {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(new byte[32])).build();
    }
}
