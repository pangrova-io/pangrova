package org.pangrova.server.coordinator.bootstrap;

import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.metastore.client.IndexBuildClient;
import org.pangrova.metastore.client.IndexPublication;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;

import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IndexAuthorityClient;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.List;
import java.util.Map;

final class MetaScalarIndexTest {
    @Test
    void onlyAnAuthorizedCurrentPublicationReportsReady() {
        var definition = new IndexAuthorityClient.Definition("idx", 1, List.of("x"), Map.of(),
                new IcebergInputReader.Snapshot(5, 6, "26".repeat(32)));
        var id = UUID.randomUUID();
        var declared = new IndexAuthorityClient.Row(id, 1, definition, Instant.EPOCH, Instant.EPOCH, Optional.empty());
        var active = new IndexAuthorityClient.Row(id, 1, definition, Instant.EPOCH, Instant.EPOCH, Optional.of(7L));
        org.junit.jupiter.api.Assertions.assertEquals(IndexState.BUILDING, MetaIndexDeclarations.state(declared));
        org.junit.jupiter.api.Assertions.assertEquals(IndexState.READY, MetaIndexDeclarations.state(active));
    }

    @Test
    void statusReadsOnlyPublishedObjectsAndNeverConvertsThemToCurrentCoverage() {
        var type = org.pangrova.indexing.api.enums.IndexType.BTREE;
        var staged = new org.pangrova.indexing.api.descriptor.IndexDescriptor("index", "idx", "lake", "db", "tbl",
                List.of("x"), type, Map.of(), IndexState.BUILDING, null, 0, "1", null,
                Instant.EPOCH, Instant.EPOCH, "tenant");
        var request = new org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest(
                staged.indexId(), "a".repeat(64), "b".repeat(64), 0, "1", type.name(),
                org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat.currentScalar(),
                1, Instant.EPOCH, Instant.EPOCH.plusSeconds(1));
        var proof = org.pangrova.persistence.indexing.api.metadata.ScalarIndexPublication.prepare(
                staged, request, List.of(output("a", 2)), 7);
        var status = org.pangrova.coordinator.indexing.ddl.ManagedIndexDeclarations.showPublication(
                proof.descriptor(), proof.manifest(), "2");
        org.junit.jupiter.api.Assertions.assertEquals(1L, status.getRaw("published_source_objects"));
        org.junit.jupiter.api.Assertions.assertEquals("SOURCE_CHANGED", status.getRaw("freshness_status"));
        org.junit.jupiter.api.Assertions.assertEquals("UNKNOWN", status.getRaw("coverage_status"));
        org.junit.jupiter.api.Assertions.assertNull(status.getRaw("current_files"));
        assertThrows(IllegalArgumentException.class, () ->
                org.pangrova.coordinator.indexing.ddl.ManagedIndexDeclarations.showPublication(staged, proof.manifest(), "1"));
    }

    @Test
    void finalDrainRevisionAdvancesEvenWhenTheServerClockIsUnchanged() {
        var now = Optional.of(Instant.EPOCH);
        var held = new IndexBuildClient.Result(true, now, 15);
        var drained = new IndexBuildClient.Result(true, now, 19);
        org.junit.jupiter.api.Assertions.assertSame(drained, MetaIndexBuildClaims.advance(held, drained));
        assertThrows(IllegalStateException.class, () -> MetaIndexBuildClaims.advance(drained, held));
        assertThrows(IllegalStateException.class, () -> MetaIndexBuildClaims.advance(drained, drained));
        assertThrows(IllegalStateException.class, () -> MetaIndexBuildClaims.advance(drained,
                new IndexBuildClient.Result(true, Optional.of(Instant.EPOCH.minusSeconds(1)), 20)));
        assertThrows(IllegalStateException.class, () -> MetaIndexBuildClaims.advance(drained,
                new IndexBuildClient.Result(true, Optional.empty(), 20)));
        assertThrows(IllegalStateException.class, () -> MetaIndexBuildClaims.advance(drained,
                new IndexBuildClient.Result(false, now, 20)));
    }

    @Test
    void receiptRequiresTheSameObjectVersionEvenWhenTheManifestAndBytesMatch() {
        var id = UUID.randomUUID();
        var selected = publication(id, "first");
        var confirmed = new IndexPublication(publication(id, "first"), 8, Instant.EPOCH, true);
        MetaScalarIndex.requireReceipt(selected, 8, confirmed);
        assertThrows(IllegalStateException.class, () -> MetaScalarIndex.requireReceipt(selected, 9, confirmed));
        assertThrows(IllegalStateException.class, () -> MetaScalarIndex.requireReceipt(selected, 8,
                new IndexPublication(selected, 8, Instant.EPOCH, false)));
        assertThrows(IllegalStateException.class, () -> MetaScalarIndex.requireReceipt(selected, 8,
                new IndexPublication(publication(id, "second"), 8, Instant.EPOCH, true)));
    }

    private static IndexPublication.Content publication(UUID id, String version) {
        var revision = new ExactObjectRevision(StorageType.S3, "32".repeat(32), "build/index.idx", version, 52);
        var mapping = new IndexPublication.Mapping("a", "s3://bucket/build/index.idx", 2, 52,
                "33".repeat(32), "6", 0, Optional.of(revision));
        return new IndexPublication.Content(id, 1, "34".repeat(32), "35".repeat(32),
                new IcebergInputReader.Snapshot(5, 6, "26".repeat(32)), 1, "36".repeat(32), List.of(mapping));
    }

    @Test
    void publicationRequiresEveryOriginalInputAndItsRowCount() {
        var a = new DataFileInfo("a", 2, 17, "parquet");
        var b = new DataFileInfo("b", 3, 21, "parquet");
        var c = new DataFileInfo("c", 3, 21, "parquet");
        var mapping = Map.of("a", output("a", 2), "b", output("b", 3));
        MetaScalarIndex.requireCoverage(List.of(b, a), mapping);
        MetaScalarIndex.requireCoverage(List.of(), Map.of());
        assertThrows(IllegalArgumentException.class, () -> MetaScalarIndex.requireCoverage(List.of(a), mapping));
        assertThrows(IllegalArgumentException.class, () -> MetaScalarIndex.requireCoverage(List.of(a, a), mapping));
        assertThrows(IllegalArgumentException.class, () -> MetaScalarIndex.requireCoverage(List.of(a, c), mapping));
        assertThrows(IllegalArgumentException.class, () -> MetaScalarIndex.requireCoverage(
                List.of(a, b), Map.of("a", output("a", 3), "b", output("b", 2))));
    }

    private static IndexFileMapping output(String path, long rows) {
        return new IndexFileMapping("index", path, path + ".index", rows, 10, "a".repeat(64),
                0, "1", 0, Instant.EPOCH, 0);
    }
}
