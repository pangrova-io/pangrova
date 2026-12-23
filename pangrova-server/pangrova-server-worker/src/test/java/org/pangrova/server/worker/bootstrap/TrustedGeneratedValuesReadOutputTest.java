package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.server.bootstrap.GeneratedValuesReadConfiguration;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedGeneratedValuesReadOutputTest {
    @Test
    void readRoleCannotBorrowWriterAndDefersProviderCredentialUntilAuthorized(@TempDir Path root) throws Exception {
        var config = config("worker", "env://readonly", 1024);
        var verified = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.GENERATED_VALUES_VERSIONED_READ,
                Set.of("GENERATED_VALUES:VERSIONED_READ_V1:" + config.sha256()));
        var calls = new AtomicInteger();
        var enrollment = WorkerGeneratedValuesReadDeployment.enrollment("worker", verified, config, () -> {
            calls.incrementAndGet();
            return Map.of("access-key-id", "fixture-key", "secret-access-key", "fixture-secret");
        });
        assertThat(WorkerGeneratedValuesReadDeployment.load(new String[0], "worker")).isEmpty();
        assertThatThrownBy(() -> WorkerGeneratedValuesReadDeployment.load(
                new String[] {"--generated-values-read-release", "/unused"}, "worker"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerGeneratedValuesReadDeployment.enrollment("foreign", verified, config, Map::of))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerGeneratedValuesReadDeployment.enrollment("worker", verified,
                config("worker", "env://another", 1024), Map::of)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerGeneratedValuesReadDeployment.enrollment("worker", verified,
                config("worker", "env://readonly", 2048), Map::of)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> verified.requireGeneratedValuesOutput(config.sha256()))
                .isInstanceOf(IllegalArgumentException.class);
        var writer = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.GENERATED_VALUES_VERSIONED_OUTPUT,
                Set.of("GENERATED_VALUES:VERSIONED_OUTPUT_V1:" + config.sha256()));
        assertThatThrownBy(() -> WorkerGeneratedValuesReadDeployment.enrollment("worker", writer, config, Map::of))
                .isInstanceOf(IllegalArgumentException.class);
        var artifact = ArtifactBinding.newBuilder().setArtifactId("generated-values-" + "22".repeat(32))
                .setGeneration("11".repeat(32));
        var authority = config.authorityFor(artifact.getArtifactId(), artifact.getGeneration());
        var request = TaskRequest.newBuilder().addOperatorBindings(OperatorBinding.newBuilder().setPlanNodeId("node")
                .addArtifacts(artifact.setOriginalGeneratedValuesStorage(authority)));
        request.getSecurityBuilder().setTenantId("tenant");
        var original = enrollment.originalRead().requireOriginal(request.build(), "node");
        assertThat(original.authority()).isEqualTo(authority);
        assertThat(original.maximumBytes()).isEqualTo(1024);
        assertThat(calls.get()).isZero();
        assertThatThrownBy(() -> enrollment.originalRead().requireOriginal(request.build(), "another"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(calls.get()).isZero();
        var route = original.readOnlyStorage().get();
        assertThat(route.getS3().getAccessKey()).isEqualTo("fixture-key");
        assertThat(route.hasQualifiedNativeIndexOutput()).isFalse();
        assertThat(route.hasQualifiedGeneratedValueOutput()).isFalse();
        assertThat(route.getQualifiedGeneratedValuesReadsCount()).isZero();
        assertThat(calls.get()).isEqualTo(1);
    }

    private static GeneratedValuesReadConfiguration config(String worker, String credential, long bytes) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("generated")
                .setConnectorProvider("lance").setCatalogIncarnationId("fixture").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        return new GeneratedValuesReadConfiguration(worker, "tenant", "s3://fixture-bucket/generated",
                StorageType.S3, "https://s3.us-east-1.amazonaws.com", "us-east-1", Map.of(), catalog, bytes, credential);
    }
}
