package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.query.PublicQuerySettingSchema;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.connector.lance.LanceConnectorFactory;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.connector.runtime.discovery.ConnectorFactoryRegistry;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The actual bundled connector role inventory, before opening any provider resource. */
class ConnectorPublicQuerySettingsRoleTest {
    @Test
    void bothServingRolesDeclareOnlyTheExistingQualifiedDwioSetting() {
        var sufficient = new PublicQuerySettingSchema.CatalogResourceBounds(8L << 20);
        var insufficient = new PublicQuerySettingSchema.CatalogResourceBounds((1L << 20) - 1);
        String key = PublicQuerySettingSchema.EAGER_FIRST_STRIPE_SETTING;
        var expected = Map.of(key, new PublicQuerySettingSchema.IntegerRule(0, 8L << 20));
        String[] commitments = new String[ConnectorRole.values().length];
        for (ConnectorRole role : List.of(ConnectorRole.COORDINATOR, ConnectorRole.WORKER)) {
            var registry = ConnectorFactoryRegistry.of(List.of(new IcebergConnectorFactory(),
                    new PaimonConnectorFactory(), new LanceConnectorFactory()), role);
            assertThat(registry.publicQuerySettings("iceberg", "lake.with.dot", sufficient)).isEqualTo(expected);
            assertThat(registry.publicQuerySettings("paimon", "lake.with.dot", sufficient)).isEqualTo(expected);
            assertThat(registry.publicQuerySettings("lance", "lake.with.dot", sufficient)).isEmpty();
            assertThat(registry.publicQuerySettings("iceberg", "lake.with.dot", insufficient)).isEmpty();
            assertThat(registry.publicQuerySettings("paimon", "lake.with.dot", insufficient)).isEmpty();
            commitments[role.ordinal()] = PublicQuerySettingSchema.catalogDeclarationSha256("lake.with.dot",
                    registry.publicQuerySettings("iceberg", "lake.with.dot", sufficient));
        }
        assertThat(commitments[ConnectorRole.COORDINATOR.ordinal()])
                .isEqualTo(commitments[ConnectorRole.WORKER.ordinal()]);
    }
}
