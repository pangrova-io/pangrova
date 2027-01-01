package org.pangrova.server.coordinator.bootstrap;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;
import org.pangrova.protocol.v2.LanceExternalReadDeclaration;
import org.pangrova.protocol.v2.LanceExternalReadField;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

class ExternalLancePlanningStatisticsTest {
    @TempDir Path directory;

    @Test
    void actualSdkVersionsSupplyOnlyTheirSelectedOrdinaryEstimates() throws Exception {
        var uri = directory.resolve("versions.lance");
        try (var allocator = new RootAllocator(64L * 1024 * 1024)) {
            try (var first = write(allocator, uri, 2, WriteParams.WriteMode.CREATE)) {
                assertThat(first.version()).isEqualTo(1);
            }
            try (var next = write(allocator, uri, 5, WriteParams.WriteMode.OVERWRITE)) {
                assertThat(next.version()).isEqualTo(2);
            }
            assertSelected(allocator, uri, 1, 2);
            assertSelected(allocator, uri, 2, 5);
        }
    }

    @Test
    void missingOrNonpositiveRowEstimateDoesNotProveAnEmptySource() {
        var empty = LanceExternalManifestObservationResult.getDefaultInstance();
        assertThat(ExternalLancePlanning.snapshotEstimates(empty)).isEqualTo(TableStatistics.UNKNOWN);
        assertThat(ExternalLancePlanning.snapshotEstimates(empty.toBuilder().setRowCount(9).build()))
                .isEqualTo(TableStatistics.UNKNOWN);
        for (long rows : List.of(0L, -1L, Long.MIN_VALUE)) {
            var result = empty.toBuilder().setRowCount(rows)
                    .setReadDeclaration(LanceExternalReadDeclaration.getDefaultInstance()).build();
            assertThat(ExternalLancePlanning.snapshotEstimates(result)).isEqualTo(TableStatistics.UNKNOWN);
        }
    }

    private static void assertSelected(RootAllocator allocator, Path uri, int version, long rows) throws Exception {
        try (var selected = Dataset.open(allocator, uri.toString(),
                new ReadOptions.Builder().setVersion(version).build())) {
            assertThat(selected.version()).isEqualTo(version);
            assertThat(selected.countRows()).isEqualTo(rows);
            var actualRows = new ArrayList<Long>();
            try (var scan = selected.newScan(); var reader = scan.scanBatches()) {
                while (reader.loadNextBatch()) {
                    var values = (BigIntVector) reader.getVectorSchemaRoot().getVector("id");
                    for (int index = 0; index < reader.getVectorSchemaRoot().getRowCount(); index++) {
                        actualRows.add(values.get(index));
                    }
                }
            }
            assertThat(actualRows).containsExactlyElementsOf(
                    LongStream.range(0, rows).map(index -> 9_007_199_254_740_993L + index).boxed().toList());
            assertThat(selected.getFragments()).hasSize(1);
            var fragment = selected.getFragments().get(0).metadata();
            assertThat(fragment.getFiles()).hasSize(1);
            assertThat(fragment.getPhysicalRows()).isEqualTo(rows);
            assertThat(fragment.getNumDeletions()).isZero();
            // Local ordinary data fixture: carry the physical facts from the actual reopened SDK version
            // through the same result fields. This does not create a signed registration or authorize a scan.
            var declaration = LanceExternalReadDeclaration.newBuilder()
                    .setPartitionId(fragment.getId()).setDataRelativePath("data/" + fragment.getFiles().get(0).getPath())
                    .addFields(LanceExternalReadField.newBuilder().setName("id").setSqlType("BIGINT")
                            .setFieldId(fragment.getFiles().get(0).getFields()[0]).setNullable(true));
            var observation = LanceExternalManifestObservationResult.parseFrom(
                    LanceExternalManifestObservationResult.newBuilder().setVersion(selected.version())
                            .setRowCount(fragment.getPhysicalRows()).setReadDeclaration(declaration).build()
                            .toByteArray());
            assertThat(ExternalLancePlanning.snapshotEstimates(observation))
                    .isEqualTo(new TableStatistics(rows, -1));
        }
    }

    private static Dataset write(RootAllocator allocator, Path uri, int rows, WriteParams.WriteMode mode)
            throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(64, true))));
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            root.allocateNew();
            var values = (BigIntVector) root.getVector("id");
            for (int i = 0; i < rows; i++) {
                values.setSafe(i, 9_007_199_254_740_993L + i);
            }
            root.setRowCount(rows);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                var stream = ArrowArrayStream.allocateNew(allocator)) {
            Data.exportArrayStream(allocator, reader, stream);
            return Dataset.create(allocator, stream, uri.toString(),
                    new WriteParams.Builder().withMode(mode)
                            .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0).build());
        }
    }
}
