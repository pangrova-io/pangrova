package org.pangrova.server.coordinator.bootstrap;

import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.pangrova.indexing.build.DataFileInfo;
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
