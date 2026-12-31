package org.pangrova.connector.paimon.scan;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PaimonDataFileOrderTest {
    @Test
    void stableSequenceSortCarriesEachOriginalDeletionFileAlong() {
        var files = List.of(file("recent.parquet", 9), file("first.parquet", 2), file("second.parquet", 2));
        var vectors = Arrays.asList(new DeletionFile("dv", 64, 16, 1L), null,
                new DeletionFile("dv", 8, 12, 2L));
        var split = split(files, vectors);
        var members = PaimonDataFileExtractor.orderedMembers(split);
        assertEquals(List.of("first.parquet", "second.parquet", "recent.parquet"),
                members.stream().map(member -> member.file().fileName()).toList());
        assertNull(members.get(0).deletionVector());
        assertEquals(8L, members.get(1).deletionVector().offset());
        assertEquals(2L, members.get(1).deletionVector().cardinality());
        assertEquals(64L, members.get(2).deletionVector().offset());
        assertEquals(1L, members.get(2).deletionVector().cardinality());
    }

    @Test
    void incompleteDeletionRosterNeverBecomesAPartiallyMappedSplit() {
        var files = List.of(file("a.parquet", 1), file("b.parquet", 2));
        var split = split(files, List.of(new DeletionFile("dv", 0, 3, 1L)));
        assertThrows(IllegalArgumentException.class, () -> PaimonDataFileExtractor.orderedMembers(split));
    }

    private static DataFileMeta file(String name, int sequence) {
        return DataFileMeta.forAppend(name, 80L, 3L, SimpleStats.EMPTY_STATS, sequence, sequence + 2L,
                0L, List.of(), null, FileSource.APPEND, null, null, null, null);
    }

    private static DataSplit split(List<DataFileMeta> files, List<DeletionFile> vectors) {
        return DataSplit.builder().withSnapshot(1).withPartition(BinaryRow.EMPTY_ROW).withBucket(0)
                .withBucketPath("file:///warehouse/bucket-0").withTotalBuckets(1)
                .withDataFiles(files).withDataDeletionFiles(vectors).isStreaming(false).rawConvertible(false).build();
    }
}
