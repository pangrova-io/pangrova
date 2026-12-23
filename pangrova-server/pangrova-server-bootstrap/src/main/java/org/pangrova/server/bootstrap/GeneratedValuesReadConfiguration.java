package org.pangrova.server.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.security.api.secret.SecretReference;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Distinct read-only profile and maximum; the original geometry grants no access. */
public record GeneratedValuesReadConfiguration(String workerId, String tenant, String root,
        StorageType provider, String endpoint, String region, Map<String, String> routingOptions,
        CatalogExecutionBinding catalog, long maximumReadBytes, String credentialRef) {
    public GeneratedValuesReadConfiguration {
        if (workerId == null || !workerId.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
                || maximumReadBytes <= 0 || maximumReadBytes > 2L * 1024 * 1024 * 1024
                || credentialRef == null || !credentialRef.matches("[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}")) {
            throw new IllegalArgumentException(
                    "Generated read requires its exact Worker, credential and bounded bytes");
        }
        SecretReference.parse(credentialRef);
        catalog = Objects.requireNonNull(catalog).toBuilder().build();
        routingOptions = Map.copyOf(routingOptions);
        new GeneratedValuesStorageGeometry(tenant, root, provider, endpoint, region, routingOptions, catalog);
    }

    @Override
    public CatalogExecutionBinding catalog() {
        return catalog.toBuilder().build();
    }

    public record Settings(String workerId, String tenant, String root, StorageType provider, String endpoint,
            String region, Map<String, String> routingOptions, byte[] catalogBinding,
            long maximumReadBytes, String credentialRef) {
        public Settings {
            routingOptions = Map.copyOf(routingOptions);
            catalogBinding = Objects.requireNonNull(catalogBinding).clone();
        }

        @Override
        public Map<String, String> routingOptions() {
            return Map.copyOf(routingOptions);
        }

        @Override
        public byte[] catalogBinding() {
            return catalogBinding.clone();
        }

        public GeneratedValuesReadConfiguration geometry() throws IOException {
            return new GeneratedValuesReadConfiguration(workerId, tenant, root, provider, endpoint, region,
                    routingOptions, CatalogExecutionBinding.parseFrom(catalogBinding), maximumReadBytes, credentialRef);
        }
    }

    /** Strict original bounded settings parser, not a provider or role admission. */
    public static GeneratedValuesReadConfiguration read(Path file) throws IOException {
        return NativeIndexDeploymentInputs.readTypedSettings(file, Settings.class).geometry();
    }

    /** Independent signed read-role digest, including the exact credential reference and maximum. */
    public String sha256() {
        var digest = Sha256Digests.sha256();
        for (String field : List.of("pangrova.generated-values.read-configuration.v1", workerId, tenant, root,
                geometry().scopeSha256(), Sha256Digests.sha256Hex(catalog.toByteArray()),
                Long.toString(maximumReadBytes), credentialRef)) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    public ArtifactStorageAuthority authorityFor(String artifactId, String generation) {
        return geometry().authorityFor(artifactId, generation);
    }

    /** Credentials resolved by the independently signed Worker only, never by the Coordinator. */
    public StorageProfile profile(Map<String, String> credentials) {
        return geometry().location(root, credentials).profile();
    }

    private GeneratedValuesStorageGeometry geometry() {
        return new GeneratedValuesStorageGeometry(tenant, root, provider, endpoint, region, routingOptions, catalog);
    }
}
