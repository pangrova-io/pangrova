package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class MetaWorkerCatalogLookupTest {
    @Test
    void initialPaimonWriterRequiresTheExactDeploymentAndOnlySecretReferences() {
        String prefix = "native.storage.s3.";
        var properties = new HashMap<>(Map.of("type", "meta", "metastore", "pangrova",
                "warehouse", "s3://bucket/warehouse", prefix + "endpoint", "http://localhost:9000",
                prefix + "region", "us-east-1", prefix + "tls-enabled", "false",
                prefix + "path-style-access", "true", prefix + "access-key", "${ENV:ACCESS}",
                prefix + "secret-key", "${ENV:PRIVATE}"));
        var storage = new ConnectorStorageContract("paimon", 1, Map.of(
                WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OTHER, RoutePolicy.REQUIRE_STANDARD_BINDING));
        java.util.function.Function<String, CatalogDescriptor> descriptor = tenant -> new CatalogDescriptor(
                "lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE, properties, "", Set.of(tenant),
                "inc", 1, CatalogDeploymentUse.SERVING, storage);
        var role = Optional.of(new PaimonOriginalSdkWriteDeployment((binding, tenant) ->
                "tenant".equals(tenant) && binding.getCatalogName().equals("lake")
                        && binding.getCatalogRevision() == 1 && binding.getCatalogIncarnationId().equals("inc"),
                java.nio.file.Path.of(".").toAbsolutePath()));
        var eligible = descriptor.apply("tenant");
        assertThat(MetaWorkerCatalogLookup.paimonReferences(eligible, Optional.empty())).isFalse();
        assertThat(MetaWorkerCatalogLookup.paimonReferences(descriptor.apply("peer"), role)).isFalse();
        assertThat(MetaWorkerCatalogLookup.paimonReferences(eligible, role)).isTrue();
        properties.put("native.storage.oss.access-key", "literal");
        assertThat(MetaWorkerCatalogLookup.paimonReferences(descriptor.apply("tenant"), role)).isFalse();
        properties.remove("native.storage.oss.access-key");
        properties.put(prefix + "secret-key", "literal");
        assertThat(MetaWorkerCatalogLookup.paimonReferences(descriptor.apply("tenant"), role)).isFalse();
    }

    @Test
    void requiresSingleUnresolvedReferencesForAllS3Credentials() {
        String prefix = "native.storage.s3.";
        var original = Map.of("type", "meta", "warehouse", "s3://bucket/warehouse",
                prefix + "endpoint", "http://localhost:9000", prefix + "region", "us-east-1",
                prefix + "tls-enabled", "false", prefix + "path-style-access", "true",
                prefix + "access-key", "${ENV:ACCESS}", prefix + "secret-key", "${ENV:PRIVATE}",
                prefix + "security-token", "${ENV:TOKEN}");
        assertThat(MetaWorkerCatalogLookup.referencesOnly(descriptor(original))).isTrue();
        for (var key : Set.of("access-key", "secret-key", "security-token")) {
            var changed = new HashMap<>(original);
            for (var invalid : Set.of("literal", "${ENV:KEY}suffix", "${ENV:A}${ENV:B}", "${ENV:}")) {
                changed.put(prefix + key, invalid);
                assertThat(MetaWorkerCatalogLookup.referencesOnly(descriptor(changed))).isFalse();
            }
            changed.remove(prefix + key);
            assertThat(MetaWorkerCatalogLookup.referencesOnly(descriptor(changed)))
                    .isEqualTo(key.equals("security-token"));
        }
    }

    @Test
    void onlyEnrolledProvidersReceiveTheUnresolvedExternalDescriptor() {
        String prefix = "native.storage.s3.";
        var properties = new HashMap<>(Map.of("external_read_root", "s3://bucket/external",
                "warehouse", "s3://bucket/warehouse", prefix + "endpoint", "http://localhost:9000",
                prefix + "region", "us-east-1", prefix + "tls-enabled", "false",
                prefix + "path-style-access", "true", prefix + "access-key", "${ENV:ACCESS}",
                prefix + "secret-key", "${ENV:PRIVATE}"));
        var storage = new ConnectorStorageContract("lance", 1, Map.of(
                WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OTHER, RoutePolicy.REQUIRE_STANDARD_BINDING));
        java.util.function.Supplier<CatalogDescriptor> target = () -> new CatalogDescriptor(
                "lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE, properties, "", Set.of("tenant"),
                "inc", 1, CatalogDeploymentUse.SERVING, storage);
        assertThat(MetaWorkerCatalogLookup.externalReferences(target.get(), Set.of())).isFalse();
        assertThat(MetaWorkerCatalogLookup.externalReferences(target.get(), Set.of(StorageType.OSS))).isFalse();
        assertThat(MetaWorkerCatalogLookup.externalReferences(target.get(), Set.of(StorageType.S3))).isTrue();
        properties.put(prefix + "access-key", "literal");
        assertThat(MetaWorkerCatalogLookup.externalReferences(target.get(), Set.of(StorageType.S3))).isFalse();
    }

    @Test
    void ordinaryWritesRequireEnrollmentAndProviderScopedReferences() {
        var storage = new ConnectorStorageContract("lance", 1, Map.of(
                WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OTHER, RoutePolicy.REQUIRE_STANDARD_BINDING));
        for (String scheme : Set.of("s3", "oss")) {
            String prefix = "native.storage." + scheme + ".";
            var properties = new HashMap<>(Map.of("warehouse", scheme + "://bucket/managed",
                    prefix + "endpoint", "https://localhost:9443", prefix + "region", "us-east-1",
                    prefix + "tls-enabled", "true", prefix + "path-style-access", "true",
                    prefix + "access-key", "${ENV:ACCESS}", prefix + "secret-key", "${ENV:PRIVATE}"));
            if (scheme.equals("oss")) properties.put(prefix + "sse-type", "AES256");
            java.util.function.Supplier<CatalogDescriptor> target = () -> new CatalogDescriptor(
                    "lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE, properties, "", Set.of("tenant"),
                    "inc", 1, CatalogDeploymentUse.SERVING, storage);
            assertThat(MetaWorkerCatalogLookup.ordinaryReferences(target.get(), false)).isFalse();
            assertThat(MetaWorkerCatalogLookup.ordinaryReferences(target.get(), true)).isTrue();
            properties.put("external_read_root", scheme + "://bucket/external");
            assertThat(MetaWorkerCatalogLookup.ordinaryReferences(target.get(), true)).isFalse();
            properties.remove("external_read_root");
            for (String name : Set.of("access-key", "secret-key", "security-token")) {
                var previous = properties.put(prefix + name, "literal");
                assertThat(MetaWorkerCatalogLookup.ordinaryReferences(target.get(), true)).isFalse();
                if (previous == null) properties.remove(prefix + name);
                else properties.put(prefix + name, previous);
            }
        }
    }

    private CatalogDescriptor descriptor(Map<String, String> properties) {
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"), "inc", 1);
    }
}
