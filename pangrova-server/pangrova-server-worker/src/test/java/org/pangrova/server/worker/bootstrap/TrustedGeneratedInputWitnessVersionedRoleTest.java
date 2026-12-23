package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.server.bootstrap.GeneratedInputWitnessVersionedDeployment;
import org.pangrova.server.bootstrap.GeneratedValuesReadConfiguration;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedGeneratedInputWitnessVersionedRoleTest {
    @Test
    void privateStartupIsExplicitlyExclusiveWithoutRequiringAnyRole() {
        GeneratedInputWitnessVersionedDeployment.requireExclusivePrivateMode(false, false);
        GeneratedInputWitnessVersionedDeployment.requireExclusivePrivateMode(true, false);
        GeneratedInputWitnessVersionedDeployment.requireExclusivePrivateMode(false, true);
        assertThatThrownBy(() -> GeneratedInputWitnessVersionedDeployment.requireExclusivePrivateMode(true, true))
                .hasMessageContaining("exactly one");
    }

    @Test
    void signedPrivateRoleIsDistinctAndOnlyOriginalBoundedGeometryMayBeEnrolled(@TempDir Path root) throws Exception {
        var configuration = config(1024, "env://readonly");
        var digest = GeneratedInputWitnessVersionedDeployment.configurationSha256(configuration);
        var proof = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.GENERATED_INPUT_WITNESS_VERSIONED_READ,
                Set.of("GENERATED_INPUT_WITNESS:VERSIONED_READ_V1:" + digest));
        var role = GeneratedInputWitnessVersionedDeployment.role(proof, configuration);
        assertThat(role.maximumBytes()).isEqualTo(1024);
        assertThat(role.tenant()).isEqualTo("tenant");
        assertThatThrownBy(() -> proof.requireGeneratedValuesRead(configuration.sha256()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> proof.requireGeneratedInputWitnessLocalRead(digest))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GeneratedInputWitnessVersionedDeployment.role(proof,
                config(1024, "env://other"))).isInstanceOf(IllegalArgumentException.class);
        var ordinary = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.GENERATED_VALUES_VERSIONED_READ,
                Set.of("GENERATED_VALUES:VERSIONED_READ_V1:" + configuration.sha256()));
        assertThatThrownBy(() -> GeneratedInputWitnessVersionedDeployment.role(ordinary, configuration))
                .isInstanceOf(IllegalArgumentException.class);
        var oversized = config(64L * 1024 * 1024 + 1, "env://readonly");
        var oversizedProof = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.GENERATED_INPUT_WITNESS_VERSIONED_READ,
                Set.of("GENERATED_INPUT_WITNESS:VERSIONED_READ_V1:"
                        + GeneratedInputWitnessVersionedDeployment.configurationSha256(oversized)));
        assertThatThrownBy(() -> GeneratedInputWitnessVersionedDeployment.role(oversizedProof, oversized))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(WorkerGeneratedInputWitnessVersionedDeployment.load(new String[0], "worker")).isEmpty();
        assertThatThrownBy(() -> WorkerGeneratedInputWitnessVersionedDeployment.load(
                new String[]{"--generated-input-witness-remote-release", "/unused"}, "worker"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static GeneratedValuesReadConfiguration config(long maximum, String credential) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("generated").setConnectorProvider("lance")
                .setCatalogIncarnationId("fixture").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        return new GeneratedValuesReadConfiguration("worker", "tenant", "s3://fixture-bucket/generated",
                StorageType.S3, "https://s3.us-east-1.amazonaws.com", "us-east-1", Map.of(), catalog, maximum, credential);
    }
}
