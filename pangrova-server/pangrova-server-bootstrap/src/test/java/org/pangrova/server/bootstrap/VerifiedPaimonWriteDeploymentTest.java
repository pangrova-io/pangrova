package org.pangrova.server.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.catalog.PaimonOriginalWriteQualification;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

import java.nio.file.Path;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VerifiedPaimonWriteDeploymentTest {
    @Test
    void noImplicitRoleOrIncompleteDeployment(@TempDir Path root) throws Exception {
        assertThat(VerifiedPaimonWriteDeployment.coordinator(new String[0], root)).isEmpty();
        assertThat(VerifiedPaimonWriteDeployment.worker(new String[0], root)).isEmpty();
        for (var option : Set.of("--paimon-write-release", "--paimon-write-trust-key",
                "--paimon-write-coordinator-artifact", "--paimon-write-drafts")) {
            var args = new String[]{option, root.toString()};
            assertThatThrownBy(() -> VerifiedPaimonWriteDeployment.coordinator(args, root))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> VerifiedPaimonWriteDeployment.worker(args, root))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void signedScopeOnlyCoversTheDeclaredTenantAndExactCatalog() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("paimon")
                .setCatalogIncarnationId("original").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var role = new PaimonOriginalWriteQualification(
                Set.of(PaimonOriginalWriteQualification.cohort(catalog, "tenant")), "a".repeat(64));
        assertThat(role.supports(catalog, "tenant")).isTrue();
        assertThat(role.supports(catalog, "other")).isFalse();
        assertThat(role.supports(catalog.toBuilder().setCatalogRevision(2).build(), "tenant")).isFalse();
        assertThat(role.supports(catalog.toBuilder().setCatalogIncarnationId("new").build(), "tenant")).isFalse();
        assertThatThrownBy(() -> role.supports(catalog.toBuilder().clearConfigurationFingerprint().build(), "tenant"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> role.supports(catalog.toBuilder().setConnectorProvider("lance").build(), "tenant"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> role.requireInventory("unverified")).isInstanceOf(IllegalArgumentException.class);
    }
}
