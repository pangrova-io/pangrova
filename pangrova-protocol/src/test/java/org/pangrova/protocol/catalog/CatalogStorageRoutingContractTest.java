package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.plugin.ConnectorStorageContract;
import org.pangrova.connector.api.plugin.ConnectorStorageContract.RoutePolicy;
import org.pangrova.connector.api.plugin.ConnectorStorageContract.WarehouseRoute;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogStorageRoutingContractTest {
    private static final Map<String, String> S3 = Map.of("warehouse", "s3://bucket/warehouse",
            "native.storage.s3.endpoint", "https://storage.example.com",
            "native.storage.s3.region", "us-east-1",
            "native.storage.s3.path-style-access", "true",
            "native.storage.s3.tls-enabled", "true",
            "native.storage.s3.access-key", "${ENV:KEY}");

    @Test
    void requiresNativeBindingForTheCurrentExecutionMatrix() {
        for (String provider : new String[]{"lance", "paimon"}) {
            assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding(provider, S3)).isTrue();
            assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding(provider,
                    Map.of("warehouse", "/tmp/fixture"))).isTrue();
            // A required binding does not imply that the requested backend is qualified.
            assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding(provider,
                    Map.of("warehouse", "oss://bucket/warehouse"))).isTrue();
        }
        assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding("iceberg", S3)).isTrue();
        assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding("iceberg",
                Map.of("warehouse", "/tmp/fixture"))).isFalse();
        assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding("iceberg",
                Map.of("warehouse", "oss://bucket/warehouse"))).isFalse();
        assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding("memory", S3)).isFalse();
    }

    @Test
    void installedPolicySelectsExistingImmutableRoutesAndPreservesUnscopedCatalogs() {
        var iceberg = new ConnectorStorageContract("iceberg", 1, Map.of(
                WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OSS, RoutePolicy.VALIDATE_ONLY,
                WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY));
        var resolved = new HashMap<>(S3);
        resolved.put("native.storage.s3.access-key", "local-test-value");
        CatalogStorageRoutingContract.validateResolved(iceberg, S3, resolved);
        assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding(iceberg, S3)).isTrue();
        assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding(
                iceberg, Map.of("warehouse", "/tmp/fixture"))).isFalse();
        var unrelated = ConnectorStorageContract.unscoped("external-test");
        assertThat(CatalogStorageRoutingContract.requireV1Compatible(unrelated)).isSameAs(unrelated);
        assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding(unrelated, S3)).isFalse();

        // A new declaration revision is not yet identified by the existing wire format.
        var next = new ConnectorStorageContract("iceberg", 2, iceberg.routes());
        assertThatThrownBy(() -> CatalogStorageRoutingContract.requireV1Compatible(next))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity v1");
    }

    @Test
    void ossCnameIsLiteralTlsOnlyAndCannotBeChangedBySecretResolution() {
        var config = new java.util.HashMap<>(Map.of(
                "warehouse", "oss://bucket/root",
                "native.storage.oss.endpoint", "https://custom.example",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "false",
                "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.addressing-mode", "cname"));
        CatalogStorageRoutingContract.validateRaw("iceberg", config);
        assertThat(CatalogStorageRoutingContract.requiresNativeExecutionBinding("iceberg", config)).isFalse();
        assertThat(CatalogStorageRoutingContract.ossAddressing(config).literal()).isEqualTo("cname");
        var resolved = new java.util.HashMap<>(config);
        resolved.remove("native.storage.oss.addressing-mode");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateResolved("iceberg", config, resolved))
                .isInstanceOf(IllegalArgumentException.class);
        resolved.put("native.storage.oss.addressing-mode", "virtual-hosted");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateResolved("iceberg", config, resolved))
                .isInstanceOf(IllegalArgumentException.class);
        config.put("native.storage.oss.path-style-access", "true");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.requireOssRouting(config))
                .isInstanceOf(IllegalArgumentException.class);
        config.put("native.storage.oss.path-style-access", "false");
        config.put("native.storage.oss.tls-enabled", "false");
        config.put("native.storage.oss.endpoint", "http://custom.example");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.requireOssRouting(config))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void immutableRouteAllowsIndependentCredentialResolution() {
        var resolved = new HashMap<>(S3);
        resolved.put("native.storage.s3.access-key", "test-value");
        for (String provider : new String[]{"iceberg", "lance", "paimon"}) {
            assertThatCode(() -> CatalogStorageRoutingContract.validateResolved(provider, S3, resolved))
                    .doesNotThrowAnyException();
        }
        resolved.put("native.storage.s3.endpoint", "https://other.example.com");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateResolved("iceberg", S3, resolved))
                .hasMessageContaining("immutable descriptor");
    }

    @Test
    void cannotResolveImplicitS3WarehouseOrEndpoint() {
        var secret = new HashMap<>(S3);
        secret.put("native.storage.s3.endpoint", "${ENV:ROUTE}");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateRaw("iceberg", secret))
                .hasMessageContaining("immutable literal");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateResolved("iceberg",
                Map.of("warehouse", "${FILE:fixture}"), S3)).hasMessageContaining("immutable");
        assertThatCode(() -> CatalogStorageRoutingContract.validateResolved("iceberg",
                Map.of("warehouse", "${FILE:fixture}"), Map.of("warehouse", "/tmp/fixture")))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsInconsistentEndpointAndTls() {
        var inconsistent = new HashMap<>(S3);
        inconsistent.put("native.storage.s3.tls-enabled", "false");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateRaw("lance", inconsistent))
                .hasMessageContaining("routing");
        inconsistent.put("native.storage.s3.endpoint", "http://storage.example.com/other");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateRaw("paimon", inconsistent))
                .hasMessageContaining("routing");
    }

    @Test
    void ossRouteHasIndependentImmutableSettings() {
        var raw = new HashMap<>(Map.of("warehouse", "oss://bucket/warehouse",
                "native.storage.oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "false",
                "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.access-key", "${ENV:OSS_KEY}"));
        var resolved = new HashMap<>(raw);
        resolved.put("native.storage.oss.access-key", "test-value");
        for (String provider : new String[]{"iceberg", "lance", "paimon"}) {
            assertThatCode(() -> CatalogStorageRoutingContract.validateResolved(provider, raw, resolved))
                    .doesNotThrowAnyException();
        }
        assertThatThrownBy(() -> CatalogStorageRoutingContract.requireS3Routing(raw))
                .hasMessageContaining("another provider");
        resolved.put("native.storage.oss.endpoint", "https://other.example.com");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateResolved("paimon", raw, resolved))
                .hasMessageContaining("immutable descriptor");
        raw.put("native.storage.s3.access-key", "not-oss");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.requireOssRouting(raw))
                .hasMessageContaining("another provider");
    }

    @Test
    void ossRouteCannotBeHiddenInSecretOrAliasedToS3() {
        var oss = Map.of("warehouse", "oss://bucket/warehouse",
                "native.storage.oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "false",
                "native.storage.oss.tls-enabled", "true");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateResolved("iceberg",
                Map.of("warehouse", "${ENV:WAREHOUSE}"), oss)).hasMessageContaining("immutable");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateResolved("iceberg", oss,
                Map.of("warehouse", "/tmp/local"))).hasMessageContaining("immutable");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateResolved("iceberg", S3, oss))
                .hasMessageContaining("immutable");
        var secret = new HashMap<>(oss);
        secret.put("native.storage.oss.endpoint", "${ENV:ENDPOINT}");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateRaw("paimon", secret))
                .hasMessageContaining("immutable literal");
        var mixed = new HashMap<>(S3);
        mixed.put("native.storage.oss.region", "cn-hangzhou");
        assertThatThrownBy(() -> CatalogStorageRoutingContract.validateRaw("iceberg", mixed))
                .hasMessageContaining("another provider");
    }
}
