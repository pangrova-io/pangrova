package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCnameRoutingTest {
    @Test
    void privateDiscoveryKeepsCanonicalCnameAndPublicNativeGateClosed() {
        var config = Map.of(
                "warehouse", "oss://fixture-bucket/root",
                "native.storage.oss.endpoint", "https://custom.example",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.path-style-access", "false",
                "native.storage.oss.addressing-mode", "cname",
                "native.storage.oss.access-key", "fixture-access",
                "native.storage.oss.secret-key", "fixture-secret");
        var location = PaimonObjectStoreCatalog.route(config);
        assertThat(location.profile().type()).isEqualTo(StorageType.OSS);
        assertThat(location.profile().addressingMode()).isEqualTo(StorageAddressingMode.CNAME);
        assertThat(location.profile().endpoint()).isEqualTo("https://custom.example");
        assertThatThrownBy(() -> new PaimonConnectorFactory().validateConfiguration(config))
                .hasMessageContaining("not qualified");
    }
}
