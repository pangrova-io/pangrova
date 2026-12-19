package org.pangrova.server.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.catalog.OriginalSdkWriteQualification;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

import java.nio.file.Path;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VerifiedSdkWriteDeploymentTest {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ConnectorFormat.class, names = {"PAIMON", "ICEBERG"})
    void noImplicitRoleOrIncompleteDeployment(ConnectorFormat format, @TempDir Path root) throws Exception {
        assertThat(VerifiedSdkWriteDeployment.coordinator(format, new String[0], root)).isEmpty();
        assertThat(VerifiedSdkWriteDeployment.worker(format, new String[0], root)).isEmpty();
        for (var option : Set.of("release", "trust-key", "coordinator-artifact", "drafts")) {
            var args = new String[]{"--" + format.connectorId() + "-write-" + option, root.toString()};
            assertThatThrownBy(() -> VerifiedSdkWriteDeployment.coordinator(format, args, root))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> VerifiedSdkWriteDeployment.worker(format, args, root))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ConnectorFormat.class, names = {"PAIMON", "ICEBERG"})
    void signedScopeOnlyCoversTheDeclaredTenantAndExactCatalog(ConnectorFormat format) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider(format.connectorId())
                .setCatalogIncarnationId("original").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var role = new OriginalSdkWriteQualification(format,
                Set.of(OriginalSdkWriteQualification.cohort(catalog, "tenant")), "a".repeat(64));
        var other = format == ConnectorFormat.ICEBERG ? ConnectorFormat.PAIMON : ConnectorFormat.ICEBERG;
        assertThatThrownBy(() -> new OriginalSdkWriteQualification(other, role.cohorts(), role.nativeInventorySha256()))
                .isInstanceOf(IllegalArgumentException.class);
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
