package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;

import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class CatalogDeploymentFingerprintParityTest {
    @Test
    void catalogAndTransportShareTheExactLegacyWireDigest() {
        var deployment = new SourceCatalogDeployment("湖", "rev-A", 7);
        var properties = new HashMap<>(Map.of("é", "📁", "a", "z"));
        var tenants = new HashSet<>(Set.of("β", "a"));
        var declaration = new SourceCatalogDeclaration(deployment, "paimon", properties, tenants);
        var transport = new CatalogDeploymentResponse("湖", "paimon", "rev-A", 7, properties, tenants);
        properties.clear();
        tenants.clear();
        var digest = CatalogDeploymentFingerprint.checksum(transport);
        assertThat(HexFormat.of().formatHex(digest.getDigest().toByteArray()))
                .isEqualTo("ee45b644b831b5541fffa5443a776798580e784ab393c756a2b35a986ccf2eba");
        assertThat(CatalogDeploymentFingerprint.matches(digest, declaration)).isTrue();
        assertThat(CatalogDeploymentFingerprint.matches(digest, transport)).isTrue();
        for (var changed : java.util.List.of(new SourceCatalogDeclaration(deployment, "iceberg",
                declaration.properties(), declaration.allowedTenants()),
                new SourceCatalogDeclaration(deployment, "paimon", declaration.properties(), Set.of("a")),
                new SourceCatalogDeclaration(deployment, "paimon", Map.of("a", "z"), declaration.allowedTenants()),
                new SourceCatalogDeclaration(new SourceCatalogDeployment("湖", "rev-B", 7), "paimon",
                        declaration.properties(), declaration.allowedTenants()))) {
            assertThat(CatalogDeploymentFingerprint.matches(digest, changed)).isFalse();
        }
    }
}
