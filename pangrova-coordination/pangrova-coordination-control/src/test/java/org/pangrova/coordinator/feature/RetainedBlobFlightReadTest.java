package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedBlobFlightReadTest {
    private static final String MEMBERSHIP = "a".repeat(64);
    private static final String SCOPE = "b".repeat(64);

    @Test
    void proofUsesTheSameCompleteCatalogBindingAsTheOriginalNativeRead() {
        var original = deployment("warehouse");
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "incarnation", 3),
                "tenant", "table-id", 1, "s3://bucket/warehouse", 2,
                "_pangrova/prepared/" + MEMBERSHIP + ".manifest", new byte[32], new byte[32], 192,
                "V2", MEMBERSHIP, 3, SCOPE);
        var binding = CatalogExecutionBindingFactory.from(original);
        var selected = SourceSnapshotCodec.encode(source, binding);

        assertThat(RetainedBlobFlightRead.requireFrozenSource(original, source, selected)).isEqualTo(binding);
        assertThatThrownBy(() -> RetainedBlobFlightRead.requireFrozenSource(deployment("changed"), source, selected))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> RetainedBlobFlightRead.requireFrozenSource(original, source,
                selected.toBuilder().setCatalog(binding.toBuilder().clearConfigurationFingerprint()).build()))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> RetainedBlobFlightRead.requireFrozenSource(original, source,
                selected.toBuilder().setVersion(3).build())).isInstanceOf(IllegalStateException.class);
    }

    private static CatalogDescriptor deployment(String warehouse) {
        return new CatalogDescriptor("catalog", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/" + warehouse), "", Set.of("tenant"), "incarnation", 3);
    }
}
