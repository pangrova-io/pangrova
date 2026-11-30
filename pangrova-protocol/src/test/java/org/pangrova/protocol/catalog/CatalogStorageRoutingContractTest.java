package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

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
}
