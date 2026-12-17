package org.pangrova.testing.integration.e2e.speculation;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import com.lancedb.lance.schema.LanceField;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.UInt8Vector;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies exact row membership, payload and stable IDs across an independently copied Lance snapshot. */
final class LanceBtreeRowsOracle {
    record Row(long stableId, long score) {}

    private LanceBtreeRowsOracle() {}

    static Map<Long, Row> read(Path root, long version, Map<Long, Long> expectedScores)
            throws Exception {
        var names = List.of("id", "score", "payload");
        var observed = new HashMap<Long, Row>();
        try (var allocator = new RootAllocator(32L << 20);
                var dataset = Dataset.open(allocator, root.toString(),
                        new ReadOptions.Builder().setVersion(Math.toIntExact(version)).build());
                var scan = dataset.newScan(new ScanOptions.Builder().columns(names).withRowId(true)
                        .batchSize(2).build());
                var batches = scan.scanBatches()) {
            assertThat(dataset.version()).isEqualTo(version);
            assertThat(dataset.getLanceSchema().fields()).extracting(LanceField::getName)
                    .containsExactlyElementsOf(names);
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                var keys = (BigIntVector) batch.getVector("id");
                var scores = (BigIntVector) batch.getVector("score");
                var payload = (BigIntVector) batch.getVector("payload");
                var stableIds = (UInt8Vector) batch.getVector("_rowid");
                for (int row = 0; row < batch.getRowCount(); row++) {
                    assertThat(stableIds.isNull(row)).isFalse();
                    assertThat(payload.getObject(row)).isEqualTo(100L);
                    var key = keys.getObject(row);
                    assertThat(scores.getObject(row)).isEqualTo(expectedScores.get(key));
                    assertThat(observed.put(key, new Row(stableIds.get(row), scores.get(row)))).isNull();
                }
            }
        }
        assertThat(observed.keySet()).containsExactlyInAnyOrderElementsOf(expectedScores.keySet());
        assertThat(observed.values()).extracting(Row::stableId).doesNotHaveDuplicates();
        return Map.copyOf(observed);
    }

}
