package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class TrustedNativeIndexWorkerReadTest {
    @TempDir
    Path root;

    @Test
    void originalPublishedGeometryDefersCredentialAndRejectsDifferentArtifact() throws Exception {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("fixture-index")
                .setConnectorProvider("lance").setCatalogIncarnationId("fixture-incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var geometry = new NativeIndexOutputConfiguration("tenant", "s3://fixture-bucket/index", StorageType.S3,
                "https://s3.us-east-1.amazonaws.com", "us-east-1", Map.of(), catalog, 1024, 2048);
        var cohort = "NATIVE_INDEX:VERSIONED_READ_V1:"
                + TrustedNativeIndexWorkerRead.configurationSha256("worker", geometry, "env://read");
        var release = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ, Set.of(cohort));
        var opens = new AtomicInteger();
        var read = new TrustedNativeIndexWorkerRead(release, "worker", geometry, "env://read", ref -> {
            assertThat(ref).isEqualTo("env://read");
            opens.incrementAndGet();
            return Map.of("access-key-id", "fixture", "secret-access-key", "fixture-secret");
        });
        assertThatIllegalArgumentException().isThrownBy(() ->
                new TrustedNativeIndexWorkerRead(release, "another-worker", geometry, "env://read", ignored -> Map.of()));

        String prefix = geometry.root() + "/v2/tenants/" + Sha256Digests.sha256Hex("tenant").substring(0, 32)
                + "/artifacts/report/attempt-1/generation-9";
        var artifact = ArtifactBinding.newBuilder().setArtifactId("report").setGeneration("9")
                .setOriginalIndexStorage(geometry.authorityFor(prefix));
        var operator = OperatorBinding.newBuilder().setPlanNodeId("p").addArtifacts(artifact);
        var task = TaskRequest.newBuilder().setSecurity(SecurityContext.newBuilder().setTenantId("tenant"))
                .addOperatorBindings(operator);
        var admittedRoute = read.requireOriginal(task.build(), "p");
        assertThat(admittedRoute.authority()).isEqualTo(geometry.authorityFor(prefix));
        assertThat(opens).hasValue(0);
        var mismatched = task.setOperatorBindings(0,
                operator.setArtifacts(0, artifact.setArtifactId("other"))).build();
        assertThatIllegalArgumentException().isThrownBy(() -> read.requireOriginal(mismatched, "p"));
        assertThat(opens).hasValue(0);
        var storage = admittedRoute.readOnlyStorage().get();
        assertThat(storage.getWarehouseUri()).isEqualTo(geometry.root());
        assertThat(storage.hasQualifiedNativeIndexOutput()).isFalse();
        assertThat(storage.getS3().getAccessKey()).isEqualTo("fixture");
        assertThat(opens).hasValue(1);
    }
}
