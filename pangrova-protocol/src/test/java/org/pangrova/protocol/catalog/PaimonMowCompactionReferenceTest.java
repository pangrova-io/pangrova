package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;

import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonMowCompactionReferenceTest {
    @Test
    void canonicalOriginalCompleteBucketKeepsDistinctPhysicalIndexCountAndExactDigest() {
        var reference = new PaimonMowCompactionReference(5, 1, 2, 3, 464,
                "1".repeat(64), "2".repeat(64));
        var scope = new CompactionPlan.Scope("3".repeat(64), "4".repeat(64), OptionalInt.of(1));
        var group = new CompactionPlan.Group(0, scope, reference.digest(), reference.wire(), 2, 464, 1024);
        assertThat(PaimonMowCompactionReference.fromOriginalGroup(group)).contains(reference);
        assertThat(reference.physicalObjects()).isEqualTo(3);
        assertThat(reference.dataFiles()).isEqualTo(2);
        var ordinary = new CompactionPlan.Group(0, scope, "5".repeat(64), "ordinary-reference", 2, 400, 1024);
        assertThat(PaimonMowCompactionReference.fromOriginalGroup(ordinary)).isEmpty();
    }

    @Test
    void typedIndependentMowIndexReceiptUsesTheSameOriginalPlan() throws Exception {
        var scope = new CatalogObjectMembership.Scope("a".repeat(64), "s3://bucket/warehouse/table");
        var root = new PaimonRetainedPublication.Root(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", "instance", 1),
                "fixture", new UUID(0, 1), "main", "db", "records", scope, 0, "fixture-schema");
        var plan = new PaimonStagedObject.Plan(root, new UUID(0, 5), 5, "b".repeat(64));
        String index = scope.tableRoot() + "/index/index-00000000-0000-0000-0000-000000000002-0";
        var slot = new PaimonStagedObject(new UUID(0, 3), plan, index, 64, "c".repeat(64),
                PaimonStagedObjectKind.MOW_DELETION_VECTOR);
        var restored = CompactionStageFrames.read(CompactionStageFrames.value(slot), PaimonStagedObject.class);
        assertThat(restored).isEqualTo(slot);
        var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                scope.namespaceId(), "warehouse/table/index/index-00000000-0000-0000-0000-000000000002-0",
                "fixture-vector-version", 64);
        assertThat(restored.verified(revision, "c".repeat(64)).version()).isEqualTo("fixture-vector-version");
        var ordinary = new PaimonStagedObject(new UUID(0, 4), plan, scope.tableRoot()
                + "/bucket-1/data.parquet", 200, "d".repeat(64));
        assertThat(ordinary.kind()).isEqualTo(PaimonStagedObjectKind.ORDINARY);
        assertThat(CompactionStageFrames.read(CompactionStageFrames.value(ordinary), PaimonStagedObject.class))
                .isEqualTo(ordinary);
    }

}
