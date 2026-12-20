package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot.Member;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergRetainedScalarAppendTest {
    @Test
    void onlyCompleteAppendAncestryOfTheSameSchemaAndDeleteFreeInventoriesQualifies() throws Exception {
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("scalar", Map.of("warehouse", "s3://fixture/warehouse"));
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "events"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            long initial = append(table, "a");
            assertThat(IcebergRetainedScalarAppend.deleteFree(table, 1)).isTrue();
            assertThat(IcebergRetainedScalarAppend.deleteFree(table, 0)).isFalse();
            long second = append(table, "b");
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, initial, 1, 2)).isTrue();
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, initial, 1, 3)).isFalse();
            long third = append(table, "c");
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, initial, 1, 3)).isTrue();
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, initial, 2, 3)).isFalse();
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, second, 1, 3)).isFalse();
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, Long.MAX_VALUE, 1, 3)).isFalse();
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, second, 2, 3)).isTrue();
            table.expireSnapshots().expireSnapshotId(second).cleanExpiredFiles(false).commit();
            assertThat(table.snapshot(second)).isNull();
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, initial, 1, 3)).isFalse();
            table.updateSchema().addColumn("extra", Types.IntegerType.get()).commit();
            append(table, "d");
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, third, 3, 4)).isFalse();
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, initial, 1, 4)).isFalse();
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath(table.location() + "/data/del.parquet").withRecordCount(1)
                    .withFileSizeInBytes(64).build()).commit();
            long deletes = table.currentSnapshot().snapshotId();
            assertThat(IcebergRetainedScalarAppend.deleteFree(table, 4)).isFalse();
            append(table, "e");
            assertThat(IcebergRetainedScalarAppend.appendedTo(table, deletes, 4, 5)).isFalse();
        }
    }

    @Test
    void changedRevisionOrChecksumCannotReuseTheOldValuesEvenAtTheSamePathAndSize() {
        var a = file("a", 2);
        var b = file("b", 3);
        var c = file("c", 1);
        var original = member("a", "v1", "a");
        var extra = member("b", "v2", "b");
        var old = Map.of(a.path(), original);
        var next = Map.of(a.path(), original, b.path(), extra);
        assertThat(IcebergRetainedScalarAppend.unchanged(old, next, List.of(a), List.of(b, a), List.of(a))).isTrue();
        for (var other : List.of(member("a", "v9", "a"), member("a", "v1", "c"))) {
            var changed = Map.of(a.path(), other, b.path(), extra);
            assertThat(IcebergRetainedScalarAppend.unchanged(old, changed, List.of(a), List.of(a, b), List.of(a)))
                    .isFalse();
        }
        for (var target : List.of(List.of(a), List.of(b, b), List.of(file("a", 1), b), List.of(b, c))) {
            assertThat(IcebergRetainedScalarAppend.unchanged(old, next, List.of(a), target, List.of(a))).isFalse();
        }
        var third = Map.of(a.path(), original, b.path(), extra, c.path(), member("c", "v3", "c"));
        for (var retained : List.of(List.of(a), List.of(a, a), List.of(c, a))) {
            assertThat(IcebergRetainedScalarAppend.unchanged(next, third, List.of(a, b), List.of(a, b, c), retained))
                    .isFalse();
        }
    }

    private static long append(Table table, String key) {
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath(table.location() + "/data/" + key + ".parquet")
                .withRecordCount(2).withFileSizeInBytes(64).build()).commit();
        return table.currentSnapshot().snapshotId();
    }

    private static SnapshotDataFile file(String key, int rows) {
        return new SnapshotDataFile("s3://fixture/" + key + ".parquet", rows, 64, "parquet");
    }

    private static Member member(String key, String version, String digest) {
        return new Member(new ExactObjectRevision(StorageType.S3, "f".repeat(64),
                key + ".parquet", version, 64), digest.repeat(64));
    }
}
