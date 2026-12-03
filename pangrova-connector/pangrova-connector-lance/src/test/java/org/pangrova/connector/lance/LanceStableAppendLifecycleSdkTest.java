package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.Fragment;
import com.lancedb.lance.FragmentMetadata;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.compaction.CompactionOptions;
import com.lancedb.lance.ipc.ScanOptions;
import com.lancedb.lance.operation.Append;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual official local SDK transaction oracle, not a managed source publication or storage provider receipt. */
class LanceStableAppendLifecycleSdkTest {
    private static final Schema SCHEMA = new Schema(List.of(Field.nullable("key", new ArrowType.Int(64, true))));

    @TempDir Path warehouse;

    @Test
    void stableRowsAreAllocatedByCommitAfterDeleteAndCompactionAndSdkRebaseIsNotCatalogCas() throws Exception {
        var uri = warehouse.resolve("stable-rows.lance");
        try (var allocator = new RootAllocator(128L * 1024 * 1024);
                var sdk = create(allocator, uri)) {
            var initial = selected(sdk);
            long initialVersion = sdk.version();
            assertThat(initial).hasSize(5);
            long retired = initial.get(5L);
            assertThat(retired).isEqualTo(initial.values().stream().mapToLong(Long::longValue).max().orElseThrow());
            sdk.delete("key=5");
            var live = new TreeMap<>(initial);
            live.remove(5L);
            long deleted = sdk.version();
            assertThat(selected(sdk)).isEqualTo(live);
            sdk.compact(CompactionOptions.builder().withTargetRowsPerFragment(20)
                    .withMaterializeDeletions(true).withMaterializeDeletionsThreshold(0.0f)
                    .withNumThreads(1).withBatchSize(2).build());
            // Compaction may itself publish several format versions; the selected base is not guessed.
            long exactBase = sdk.version();
            assertThat(exactBase).isGreaterThan(deleted);
            assertThat(selected(sdk)).isEqualTo(live);

            // Independently prepared Worker fragments have no stable identity allocation yet.
            var left = prepare(allocator, uri, 6L, 7L);
            var right = prepare(allocator, uri, 8L, 9L);
            assertThat(left).isNotEmpty().allMatch(fragment -> fragment.getRowIdMeta() == null);
            assertThat(right).isNotEmpty().allMatch(fragment -> fragment.getRowIdMeta() == null);
            assertThat(sdk.version()).isEqualTo(exactBase);
            assertThat(selected(sdk)).isEqualTo(live);

            try (var first = append(sdk, exactBase, left)) {
                var firstRows = selected(first);
                assertThat(first.version()).isEqualTo(exactBase + 1);
                assertThat(firstRows).containsAllEntriesOf(live).hasSize(6);
                assertThat(firstRows.get(6L)).isGreaterThan(retired);
                assertThat(firstRows.get(7L)).isGreaterThan(retired);
                assertThat(first.getFragments()).allMatch(fragment -> fragment.metadata().getRowIdMeta() != null);
                long firstHigh = firstRows.values().stream().mapToLong(Long::longValue).max().orElseThrow();

                // Official SDK optimistic append can rebase. Pangrova's existing reserved source authority
                // requires the exact base+1 version and CAS, so this second local result is NOT its success.
                try (var second = append(sdk, exactBase, right)) {
                    var secondRows = selected(second);
                    assertThat(second.version()).isEqualTo(exactBase + 2);
                    assertThat(secondRows).containsAllEntriesOf(firstRows).hasSize(8);
                    assertThat(secondRows.get(8L)).isGreaterThan(firstHigh);
                    assertThat(secondRows.get(9L)).isGreaterThan(firstHigh);
                    assertThat(second.getFragments()).allMatch(fragment -> fragment.metadata().getRowIdMeta() != null);
                    assertThat(selected(first)).isEqualTo(firstRows);
                }
            }
            try (var historical = Dataset.open(allocator, uri.toString(),
                    new ReadOptions.Builder().setVersion(Math.toIntExact(initialVersion)).build())) {
                assertThat(selected(historical)).isEqualTo(initial);
            }
            try (var historical = Dataset.open(allocator, uri.toString(),
                    new ReadOptions.Builder().setVersion(Math.toIntExact(deleted)).build())) {
                assertThat(selected(historical)).isEqualTo(live);
            }
        }
    }

    private static Dataset create(RootAllocator allocator, Path uri) throws Exception {
        var buffer = new ByteArrayOutputStream();
        try (var root = rows(allocator, 1, 2, 3, 4, 5);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                var stream = ArrowArrayStream.allocateNew(allocator)) {
            Data.exportArrayStream(allocator, reader, stream);
            return Dataset.create(allocator, stream, uri.toString(), new WriteParams.Builder()
                    .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0)
                    .withEnableStableRowIds(true).withMaxRowsPerFile(2).build());
        }
    }

    private static VectorSchemaRoot rows(RootAllocator allocator, long... keys) {
        var root = VectorSchemaRoot.create(SCHEMA, allocator);
        try {
            root.allocateNew();
            for (int i = 0; i < keys.length; i++) {
                ((BigIntVector) root.getVector("key")).setSafe(i, keys[i]);
            }
            root.setRowCount(keys.length);
            return root;
        } catch (RuntimeException | Error failure) {
            root.close();
            throw failure;
        }
    }

    private static List<FragmentMetadata> prepare(RootAllocator allocator, Path uri, long... keys) {
        try (var root = rows(allocator, keys)) {
            return Fragment.create(uri.toString(), allocator, root, new WriteParams.Builder()
                    .withMode(WriteParams.WriteMode.APPEND).withEnableStableRowIds(true)
                    .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0).withMaxRowsPerFile(2).build());
        }
    }

    private static Dataset append(Dataset selected, long version, List<FragmentMetadata> fragments) {
        return selected.commitTransaction(selected.newTransactionBuilder().readVersion(version)
                .operation(Append.builder().fragments(fragments).build()).build());
    }

    private static Map<Long, Long> selected(Dataset sdk) throws Exception {
        var result = new TreeMap<Long, Long>();
        var rowIds = new HashSet<Long>();
        var options = new ScanOptions.Builder().columns(List.of("key")).withRowId(true).batchSize(2).build();
        try (var scan = sdk.newScan(options); var reader = scan.scanBatches()) {
            while (reader.loadNextBatch()) {
                var root = reader.getVectorSchemaRoot();
                for (int row = 0; row < root.getRowCount(); row++) {
                    long key = ((BigIntVector) root.getVector("key")).get(row);
                    long stable = ((UInt8Vector) root.getVector("_rowid")).get(row);
                    assertThat(result.put(key, stable)).isNull();
                    assertThat(rowIds.add(stable)).isTrue();
                }
            }
        }
        return Map.copyOf(result);
    }
}
