package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.source.DataSplit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonRetainedFileScanContractTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void preservesPaimonSdkGroupedFileSelectionWithoutRepeatedSiblingFiltering() throws Exception {
        var io = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(io, new Path(directory.toString()))) {
            var table = PaimonAppendManifestClosureTest.table(catalog);
            PaimonAppendManifestClosureTest.append(table, 10);
            PaimonAppendManifestClosureTest.append(table, 20);
            var snapshot = table.snapshotManager().latestSnapshot();
            var closure = PaimonAppendManifestClosure.inspectSelection(
                    table, snapshot, io, PaimonAppendManifestClosure.Budget.maximum());
            assertThat(closure.dataFiles()).hasSize(2);
            for (var data : closure.dataFiles().values()) {
                assertThat(data.rows()).isOne();
                assertThat(data.bytes()).isEqualTo(Files.size(java.nio.file.Path.of(data.uri())));
                assertThat(data.schemaId()).isEqualTo(snapshot.schemaId());
            }
            var builder = table.newReadBuilder();
            var grouped = builder.newScan().plan().splits().stream().map(DataSplit.class::cast)
                    .filter(split -> split.dataFiles().size() > 1).findFirst().orElseThrow();
            assertThat(grouped.dataFiles()).hasSize(2);
            var values = new ArrayList<Long>();
            for (var file : grouped.dataFiles()) {
                var reference = grouped.filterDataFile(candidate -> candidate == file).orElseThrow();
                var actual = PaimonRetainedFileScan.singleFile(grouped, file);
                assertThat(actual).isEqualTo(reference);
                assertThat(actual.snapshotId()).isEqualTo(reference.snapshotId());
                assertThat(actual.partition()).isEqualTo(reference.partition());
                assertThat(actual.bucket()).isEqualTo(reference.bucket());
                assertThat(actual.bucketPath()).isEqualTo(reference.bucketPath());
                assertThat(actual.totalBuckets()).isEqualTo(reference.totalBuckets());
                assertThat(actual.convertToRawFiles()).isEqualTo(reference.convertToRawFiles());
                assertThat(actual.rowCount()).isOne();
                try (var rows = builder.newRead().createReader(actual).toCloseableIterator()) {
                    PaimonCatalogAppendSession.readExactRows(rows, actual.rowCount(), row -> values.add(row.getLong(0)));
                }
            }
            assertThat(values).containsExactlyInAnyOrderElementsOf(List.of(10L, 20L));
        }
    }
}
