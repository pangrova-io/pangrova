package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.server.bootstrap.GeneratedValuesOutputConfiguration;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedGeneratedValuesOutputTest {
    private static final String ARTIFACT = "generated-values-" + "22".repeat(32);
    private static final String GENERATION = "11".repeat(32);

    @Test
    void signedOriginalStorageRoleCannotBeBorrowedOrMoved(@TempDir Path root) throws Exception {
        var exact = geometry("worker", StorageType.S3, "s3://fixture-bucket/generated", 2048);
        var verified = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.GENERATED_VALUES_VERSIONED_OUTPUT,
                Set.of("GENERATED_VALUES:VERSIONED_OUTPUT_V1:" + exact.sha256()));
        var installed = WorkerGeneratedValuesOutputDeployment.enrollment("worker", verified, exact);
        assertThat(installed.workerId()).isEqualTo("worker");
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.enrollment("foreign", verified, exact))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.enrollment("worker", verified,
                geometry("worker", StorageType.S3, "s3://fixture-bucket/other", 2048)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.enrollment("worker", verified,
                geometry("worker", StorageType.S3, "s3://fixture-bucket/generated", 4096)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> verified.requireNativeIndexOutput(exact.sha256()))
                .isInstanceOf(IllegalArgumentException.class);
        var index = TrustedOfficialIndexWorkerReleaseTest.signed(root, TrustedReleaseRole.NATIVE_INDEX_VERSIONED_OUTPUT,
                Set.of("NATIVE_INDEX:VERSIONED_OUTPUT_V1:" + exact.sha256()));
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.enrollment("worker", index, exact))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(WorkerGeneratedValuesOutputDeployment.load(new String[0], "worker")).isEmpty();
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.load(
                new String[]{"--generated-values-output-release", "/unused"}, "worker"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void exactOriginalJobAndProviderScopeNeverPermitAnotherRootOrGeneration() {
        var exact = geometry("worker", StorageType.S3, "s3://fixture-bucket/generated", 2048);
        var authority = exact.authorityFor(ARTIFACT, GENERATION);
        var request = task(exact);
        var accepted = WorkerGeneratedValuesOutputDeployment.requireOriginal(exact, request);
        assertThat(accepted.authority()).isEqualTo(authority);
        assertThat(accepted.writeBytes()).isEqualTo(2048);
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.requireOriginal(exact,
                request.toBuilder().setAttempt(request.getAttempt().toBuilder().setQueryOrJobId("other")).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.requireOriginal(exact,
                request.toBuilder().setSecurity(request.getSecurity().toBuilder().setTenantId("other")).build()))
                .isInstanceOf(IllegalArgumentException.class);
        var foreign = geometry("worker", StorageType.S3, "s3://fixture-bucket/other", 2048);
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.requireOriginal(exact, task(foreign)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> exact.authorityFor("../invalid", GENERATION)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ossAndS3UseDistinctOriginalProviderScope() {
        var s3 = geometry("worker", StorageType.S3, "s3://fixture-bucket/generated", 2048);
        var oss = geometry("worker", StorageType.OSS, "oss://fixture-bucket/generated", 2048);
        var accepted = WorkerGeneratedValuesOutputDeployment.requireOriginal(oss, task(oss));
        assertThat(accepted.authority().getExactRevisionProvider())
                .isEqualTo(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        assertThat(accepted.authority().getRequireS3Version()).isFalse();
        assertThat(s3.sha256()).isNotEqualTo(oss.sha256());
        assertThatThrownBy(() -> WorkerGeneratedValuesOutputDeployment.requireOriginal(s3, task(oss)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void signedSettingsKeepOwnedRoutingOptionsAndCatalogBytes() {
        var routing = new java.util.HashMap<>(Map.of("path-style", "true"));
        byte[] catalog = {1, 2};
        var settings = new GeneratedValuesOutputConfiguration.Settings("worker", "tenant",
                "s3://fixture-bucket/generated", StorageType.S3, "https://s3.us-east-1.amazonaws.com",
                "us-east-1", routing, catalog, 2048);
        routing.put("path-style", "false");
        catalog[0] = 0;
        settings.catalogBinding()[1] = 0;
        assertThat(settings.routingOptions()).containsExactlyEntriesOf(Map.of("path-style", "true"));
        assertThat(settings.catalogBinding()).containsExactly(1, 2);
    }

    private static TaskRequest task(GeneratedValuesOutputConfiguration configuration) {
        var authority = configuration.authorityFor(ARTIFACT, GENERATION);
        String job = "generated-values-build:tenant-" + Sha256Digests.sha256Hex("tenant").substring(0, 32)
                + ":" + ARTIFACT + ":generation:" + GENERATION;
        var output = ArtifactWriteBinding.newBuilder().setArtifactId(ARTIFACT).setGeneration(GENERATION)
                .setStagingUri(authority.getRootUri()).setStorageAuthority(authority);
        var request = TaskRequest.newBuilder();
        request.getAttemptBuilder().setQueryOrJobId(new GenerationJobKey("tenant", job).executionId());
        request.getSecurityBuilder().setTenantId("tenant");
        return request.addOperatorBindings(OperatorBinding.newBuilder().setOutputArtifact(output)).build();
    }

    private static GeneratedValuesOutputConfiguration geometry(
            String worker, StorageType provider, String root, long writeBytes) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("fixture-generated")
                .setConnectorProvider("lance").setCatalogIncarnationId("fixture-incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        return new GeneratedValuesOutputConfiguration(worker, "tenant", root, provider,
                provider == StorageType.S3 ? "https://s3.us-east-1.amazonaws.com" : "https://oss-cn-hangzhou.aliyuncs.com",
                provider == StorageType.S3 ? "us-east-1" : "cn-hangzhou", Map.of(), catalog, writeBytes);
    }
}
