package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCnameRoutingTest {
    @Test
    void unqualifiedCnameCannotSilentlyUseTheLegacyVirtualHostedLoader() {
        var config = Map.of(
                "warehouse", "oss://fixture-bucket/root",
                "native.storage.oss.endpoint", "https://custom.example",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.path-style-access", "false",
                "native.storage.oss.addressing-mode", "cname",
                "native.storage.oss.access-key", "fixture-access",
                "native.storage.oss.secret-key", "fixture-secret");
        assertThatThrownBy(() -> PaimonObjectStoreCatalog.mappedOptions(config))
                .hasMessageContaining("qualified virtual-hosted addressing");
    }
}
