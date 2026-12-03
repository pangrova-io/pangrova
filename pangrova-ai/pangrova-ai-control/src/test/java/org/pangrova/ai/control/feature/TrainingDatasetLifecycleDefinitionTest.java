package org.pangrova.ai.control.feature;

import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;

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
                TrainingDatasetReadStrategy.MATERIALIZED, hash);
        assertThat(definition.outputSchemaSha256()).isEqualTo(hash);
        assertThatThrownBy(() -> new TrainingDatasetLifecycleStore.Definition(key, source, List.of("id"),
                encoded, "0".repeat(64), Instant.EPOCH.plusSeconds(60), "pin",
                TrainingDatasetReadStrategy.MATERIALIZED, hash))
                .hasMessageContaining("checksum differs");
    }

    @Test
    void onlyExplicitPrivatePaimonSnapshotCanQualifyOneMember() {
        var key = new TrainingDatasetLifecycleStore.Key(
                new FeatureCatalogStore.TrainingDatasetId("tenant", "lake", "raw", "dataset"), 1);
        var paimon = new TrainingDatasetLifecycleStore.Source("lake.raw.table", "1", "PAIMON",
                "table-uuid", "oss://bucket/table", "schema-identity");
        String bytes = Base64.getEncoder().encodeToString(new byte[]{1, 2, 3});
        String hash = Sha256Digests.sha256Hex(new byte[]{1, 2, 3});
        var ordinary = new TrainingDatasetLifecycleStore.Definition(key, paimon, List.of("id"),
                bytes, hash, Instant.EPOCH.plusSeconds(60), "pin",
                TrainingDatasetReadStrategy.SNAPSHOT, hash);
        var singleton = new TrainingDatasetLifecycleStore.Definition(key, paimon, List.of("id"),
                bytes, hash, Instant.EPOCH.plusSeconds(60), "pin",
                TrainingDatasetReadStrategy.SNAPSHOT, hash, true);
        assertThat(ordinary.privateSingletonQualification()).isFalse();
        assertThat(ordinary.qualifiesMemberCount(1)).isFalse();
        assertThat(ordinary.qualifiesMemberCount(2)).isTrue();
        assertThat(singleton.privateSingletonQualification()).isTrue();
        assertThat(singleton.qualifiesMemberCount(1)).isTrue();
        assertThat(singleton.qualifiesMemberCount(2)).isFalse();
        assertThat(singleton.qualifiesMemberCount(0)).isFalse();
        assertThat(singleton).isNotEqualTo(ordinary);
        assertThatThrownBy(() -> new TrainingDatasetLifecycleStore.Definition(key, paimon, List.of("id"),
                bytes, hash, Instant.EPOCH.plusSeconds(60), "pin",
                TrainingDatasetReadStrategy.MATERIALIZED, hash, true))
                .hasMessageContaining("requires retained Paimon snapshot metadata");
        var iceberg = new TrainingDatasetLifecycleStore.Source("lake.raw.table", "1", "ICEBERG",
                "table-uuid", "file:/data/table", "schema-identity");
        assertThatThrownBy(() -> new TrainingDatasetLifecycleStore.Definition(key, iceberg, List.of("id"),
                bytes, hash, Instant.EPOCH.plusSeconds(60), "pin",
                TrainingDatasetReadStrategy.SNAPSHOT, hash, true))
                .hasMessageContaining("requires retained Paimon snapshot metadata");
    }

    @Test
    void servingS3PaimonAndIcebergShapePreservesIndependentMemberOrder() {
        var key = new TrainingDatasetLifecycleStore.Key(
                new FeatureCatalogStore.TrainingDatasetId("tenant", "lake", "raw", "dataset"), 1);
        var iceberg = new TrainingDatasetLifecycleStore.Source("ice.raw.table", "7", "ICEBERG",
                "iceberg-uuid", "file:/data/iceberg", "schema-identity");
        var paimon = new TrainingDatasetLifecycleStore.Source("lake.raw.table", "3", "PAIMON",
                "paimon-uuid", "s3://bucket/lake/table", "schema-identity");
        byte[] schema = {1, 2, 3};
        String hash = Sha256Digests.sha256Hex(schema);
        var definition = new TrainingDatasetLifecycleStore.Definition(key, iceberg, List.of("id"),
                Base64.getEncoder().encodeToString(schema), hash, Instant.EPOCH.plusSeconds(60), "pin",
                TrainingDatasetReadStrategy.SNAPSHOT, hash, false, true);
        var first = new DatasetSourceHold(iceberg, hash, "iceberg-reference", "pin");
        var second = new DatasetSourceHold(paimon, hash, "paimon-reference", "independent-pin");
        assertThat(DatasetSourceHold.validate(List.of(second, first), definition,
                Map.of(iceberg.id(), iceberg.snapshot(), paimon.id(), paimon.snapshot())))
                .containsExactly(first, second);
    }
}
