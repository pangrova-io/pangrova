package org.pangrova.server.bootstrap;

import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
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
    @org.junit.jupiter.params.provider.EnumSource(value = OriginalSdkWriter.class)
    void noImplicitRoleOrIncompleteDeployment(OriginalSdkWriter writer, @TempDir Path root) throws Exception {
        assertThat(VerifiedSdkWriteDeployment.coordinator(writer, new String[0], root)).isEmpty();
        assertThat(VerifiedSdkWriteDeployment.worker(writer, new String[0], root)).isEmpty();
        for (var option : Set.of("release", "trust-key", "coordinator-artifact", "drafts")) {
            var args = new String[]{"--" + writer.connectorId() + "-write-" + option, root.toString()};
            assertThatThrownBy(() -> VerifiedSdkWriteDeployment.coordinator(writer, args, root))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> VerifiedSdkWriteDeployment.worker(writer, args, root))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = OriginalSdkWriter.class)
    void signedScopeOnlyCoversTheDeclaredTenantAndExactCatalog(OriginalSdkWriter writer) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider(writer.connectorId())
                .setCatalogIncarnationId("original").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var role = new OriginalSdkWriteQualification(writer,
                Set.of(OriginalSdkWriteQualification.cohort(catalog, "tenant")), "a".repeat(64));
        assertThat(OriginalSdkWriter.forProvider(catalog.getConnectorProvider())).isSameAs(writer);
        assertThatThrownBy(() -> OriginalSdkWriteQualification.cohort(
                catalog.toBuilder().setConnectorProvider("lance").build(), "tenant"))
                .isInstanceOf(IllegalArgumentException.class);
        var other = writer == OriginalSdkWriter.ICEBERG_112 ? OriginalSdkWriter.PAIMON_211 : OriginalSdkWriter.ICEBERG_112;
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
