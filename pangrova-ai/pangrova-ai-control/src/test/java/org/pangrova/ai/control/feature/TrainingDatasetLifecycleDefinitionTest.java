package org.pangrova.ai.control.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Instant;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetLifecycleDefinitionTest {
    @Test
    void outputSchemaDigestMustMatchTheExactImmutableBytes() {
        var key = new TrainingDatasetLifecycleStore.Key(
                new FeatureCatalogStore.TrainingDatasetId("tenant", "lake", "raw", "dataset"), 1);
        var source = new TrainingDatasetLifecycleStore.Source("lake.raw.table", "1", "iceberg",
                "table-uuid", "file:/data/table", "schema-identity");
        byte[] schema = {1, 2, 3};
        String encoded = Base64.getEncoder().encodeToString(schema);
        String hash = Sha256Digests.sha256Hex(schema);
        var definition = new TrainingDatasetLifecycleStore.Definition(key, source, List.of("id"),
                encoded, hash, Instant.EPOCH.plusSeconds(60), "pin",
                TrainingDatasetLifecycleStore.ReadStrategy.MATERIALIZED, hash);
        assertThat(definition.outputSchemaSha256()).isEqualTo(hash);
        assertThatThrownBy(() -> new TrainingDatasetLifecycleStore.Definition(key, source, List.of("id"),
                encoded, "0".repeat(64), Instant.EPOCH.plusSeconds(60), "pin",
                TrainingDatasetLifecycleStore.ReadStrategy.MATERIALIZED, hash))
                .hasMessageContaining("checksum differs");
    }
}
