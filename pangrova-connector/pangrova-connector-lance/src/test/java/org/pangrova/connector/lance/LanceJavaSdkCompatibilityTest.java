package org.pangrova.connector.lance;

import com.lancedb.lance.BlobFile;
import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.WriteParams.LanceFileVersion;
import com.lancedb.lance.compaction.CompactionOptions;
import com.lancedb.lance.ipc.ScanOptions;
import com.lancedb.lance.merge.MergeInsertParams;
import com.lancedb.lance.schema.ColumnAlteration;
import com.lancedb.lance.schema.SqlExpressions;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.LargeVarBinaryVector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Independent pinned Java SDK format qualification. It never substitutes a Java producer
 * or direct filesystem discovery for Pangrova's Native accepted-manifest storage authority.
 */
class LanceJavaSdkCompatibilityTest {
    private static final String KEY = "key";
    private static final String BLOB = "payload";
    private static final String ROW_ID = "_rowid";
    private static final String ROW_ADDRESS = "_rowaddr";
    private static final String LEGACY_BLOB = "lance-encoding:blob";
    private static final String EXTENSION_NAME = "ARROW:extension:name";
    private static final String SEMANTIC_BLOB = "lance.blob.v2";
    private static final int CHUNK_BYTES = 64 * 1024;
    private static final int FIXTURE_BYTES = 2 * 1024 * 1024;
    private static final long MAX_FIXTURE_ARROW_BYTES = 128L * 1024 * 1024;
    private static final Field KEY_FIELD = Field.nullable(KEY, new ArrowType.Int(64, true));
    private static final Schema ROW_SCHEMA = new Schema(List.of(KEY_FIELD,
            Field.nullable("score", new ArrowType.Int(64, true))));

    @TempDir Path warehouse;

    @Test
    void v20LegacyBlobReadsBoundedPayloadsByStableIdAndKeepsNullDescriptor() throws Exception {
        qualifyLegacyBlob(LanceFileVersion.V2_0, 0);
    }

    @Test
    void v22LegacyBlobStillUsesTwoFieldDescriptorsAndBoundedPayloadReads() throws Exception {
        qualifyLegacyBlob(LanceFileVersion.V2_2, 2);
    }

    @Test
    void experimentalV22DoesNotEncodeSemanticBlobAsModernPackedDescriptor() throws Exception {
        // Small schema-only qualification: never exercise an unqualified semantic payload read.
        try (var allocator = new RootAllocator(MAX_FIXTURE_ARROW_BYTES)) {
            for (boolean ranged : List.of(false, true)) {
                var children = new ArrayList<>(List.of(Field.nullable("data", ArrowType.LargeBinary.INSTANCE),
                        Field.nullable("uri", ArrowType.Utf8.INSTANCE)));
                if (ranged) {
                    children.add(Field.nullable("position", new ArrowType.Int(64, false)));
                    children.add(Field.nullable("size", new ArrowType.Int(64, false)));
                }
                var blob = new Field(BLOB, new FieldType(true, ArrowType.Struct.INSTANCE, null,
                        Map.of(EXTENSION_NAME, SEMANTIC_BLOB, "ARROW:extension:metadata", "")), children);
                var schema = new Schema(List.of(KEY_FIELD, blob));
                var input = ipc(allocator, schema, 2, root -> {
                    var keys = (BigIntVector) root.getVector(KEY);
                    var values = (StructVector) root.getVector(BLOB);
                    var data = (LargeVarBinaryVector) values.getChild("data");
                    var uri = (VarCharVector) values.getChild("uri");
                    keys.setSafe(0, 0);
                    keys.setSafe(1, 1);
                    values.setNull(0);
                    data.setNull(0);
                    values.setIndexDefined(1);
                    data.setSafe(1, new byte[]{1, 2, 3});
                    uri.setNull(0);
                    uri.setNull(1);
                    if (ranged) {
                        for (String range : List.of("position", "size")) {
                            var vector = (UInt8Vector) values.getChild(range);
                            vector.setNull(0);
                            vector.setNull(1);
                        }
                    }
                });
                String uri = warehouse.resolve("semantic-" + ranged + ".lance").toString();
                try (var sdk = create(allocator, uri, input, LanceFileVersion.V2_2)) {
                    assertThat(sdk.version()).isEqualTo(1);
                    var field = sdk.getLanceSchema().fields().get(1);
                    assertThat(field.getMetadata()).containsEntry(EXTENSION_NAME, SEMANTIC_BLOB);
                    assertThat(field.getChildren()).hasSize(children.size());
                    var childIds = field.getChildren().stream().map(child -> child.getId()).toList();
                    assertThat(sdk.getFragments()).isNotEmpty();
                    for (var fragment : sdk.getFragments()) {
                        for (var file : fragment.metadata().getFiles()) {
                            assertThat(file.getFileMajorVersion()).isEqualTo(2);
                            assertThat(file.getFileMinorVersion()).isEqualTo(2);
                            var ids = Arrays.stream(file.getFields()).boxed().toList();
                            // This older Java SDK writes the ordinary logical child carriers;
                            // a qualified modern Blob v2 writer would store the parent as one descriptor column.
                            assertThat(ids).containsAll(childIds).doesNotContain(field.getId());
                        }
                    }
                }
            }
        }
    }

    @Test
    void v20StableRowsSurviveMergeDeleteSchemaChangeAndCompaction() throws Exception {
        qualifyStableRows(LanceFileVersion.V2_0);
    }

    @Test
    void experimentalV22ScalarStableRowsSurviveTheSameIndependentSdkOperations() throws Exception {
        qualifyStableRows(LanceFileVersion.V2_2);
    }

    private void qualifyLegacyBlob(LanceFileVersion version, int minor) throws Exception {
        var blob = new Field(BLOB, new FieldType(true, ArrowType.LargeBinary.INSTANCE, null,
                Map.of(LEGACY_BLOB, "true")), List.of());
        var schema = new Schema(List.of(KEY_FIELD, blob));
        byte[] large = new byte[FIXTURE_BYTES];
        new Random(1234).nextBytes(large);
        var expected = Arrays.asList(null, new byte[0], new byte[]{1, 2, 3}, large);
        String uri = warehouse.resolve("legacy-" + version.name() + ".lance").toString();
        try (var allocator = new RootAllocator(MAX_FIXTURE_ARROW_BYTES)) {
            var input = ipc(allocator, schema, expected.size(), root -> {
                var keys = (BigIntVector) root.getVector(KEY);
                var values = (LargeVarBinaryVector) root.getVector(BLOB);
                for (int i = 0; i < expected.size(); i++) {
                    keys.setSafe(i, i);
                    if (expected.get(i) == null) {
                        values.setNull(i);
                    } else {
                        values.setSafe(i, expected.get(i));
                    }
                }
            });
            try (var sdk = create(allocator, uri, input, version)) {
                assertThat(sdk.getLanceSchema().fields().get(1).getMetadata()).containsEntry(LEGACY_BLOB, "true");
                assertThat(sdk.getFragments()).hasSize(2);
                for (var fragment : sdk.getFragments()) {
                    assertThat(fragment.metadata().getRowIdMeta()).isNotNull();
                    for (var file : fragment.metadata().getFiles()) {
                        assertThat(file.getFileMajorVersion()).isEqualTo(2);
                        assertThat(file.getFileMinorVersion()).isEqualTo(minor);
                    }
                }
                var initial = blobDescriptors(sdk);
                assertThat(initial.keySet()).containsExactlyInAnyOrder(0L, 1L, 2L, 3L);
                if (minor == 0) {
                    assertThat(initial.get(0L).outerNull()).isFalse();
                    assertThat(initial.get(0L).position()).isEqualTo(1);
                    assertThat(initial.get(0L).size()).isZero();
                } else {
                    assertThat(initial.get(0L).outerNull()).isTrue();
                }
                assertThat(initial.get(1L).outerNull()).isFalse();
                assertThat(initial.get(1L).position()).isZero();
                assertThat(initial.get(1L).size()).isZero();
                assertThat(initial.get(2L).size()).isEqualTo(3);
                assertThat(initial.get(3L).size()).isEqualTo(FIXTURE_BYTES);

                // Unlike ordinal batch selection, exact single stable-ID requests
                // preserve the selected handle. Nullness still belongs to the descriptor.
                verifyStableBlob(sdk, initial.get(0L).rowId(), new byte[0]);
                verifyStableBlob(sdk, initial.get(1L).rowId(), expected.get(1));
                verifyStableBlob(sdk, initial.get(2L).rowId(), expected.get(2));

                long stableId = initial.get(3L).rowId();
                verifyStableBlob(sdk, stableId, large);
                sdk.delete("key = 2");
                var current = blobDescriptors(sdk);
                assertThat(current.keySet()).containsExactlyInAnyOrder(0L, 1L, 3L);
                assertThat(current.get(3L).rowId()).isEqualTo(stableId);
                assertThat(sdk.getFragments()).anyMatch(fragment -> fragment.metadata().getDeletionFile() != null);
                verifyStableBlob(sdk, stableId, large);
                try (var historical = Dataset.open(allocator, uri, new ReadOptions.Builder().setVersion(1).build())) {
                    assertThat(blobDescriptors(historical)).isEqualTo(initial);
                    verifyStableBlob(historical, stableId, large);
                    verifyIndependentSnapshotRanges(sdk, historical, stableId, large);
                }
            }
        }
    }

    private static Map<Long, BlobDescriptor> blobDescriptors(Dataset sdk) throws Exception {
        var result = new HashMap<Long, BlobDescriptor>();
        try (var scan = sdk.newScan(new ScanOptions.Builder().columns(List.of(KEY, BLOB))
                .withRowId(true).withRowAddress(true).batchSize(2).build());
                var rows = scan.scanBatches()) {
            var blob = rows.getVectorSchemaRoot().getSchema().findField(BLOB);
            assertThat(blob.getType()).isEqualTo(ArrowType.Struct.INSTANCE);
            assertThat(blob.getChildren()).extracting(Field::getName).containsExactly("position", "size");
            assertThat(blob.getChildren()).allMatch(child -> child.getType().equals(new ArrowType.Int(64, false)));
            while (rows.loadNextBatch()) {
                var root = rows.getVectorSchemaRoot();
                var keys = (BigIntVector) root.getVector(KEY);
                var descriptor = (StructVector) root.getVector(BLOB);
                var rowIds = (UInt8Vector) root.getVector(ROW_ID);
                var addresses = (UInt8Vector) root.getVector(ROW_ADDRESS);
                var positions = (UInt8Vector) descriptor.getChild("position");
                var sizes = (UInt8Vector) descriptor.getChild("size");
                for (int i = 0; i < root.getRowCount(); i++) {
                    boolean outerNull = descriptor.isNull(i);
                    var value = new BlobDescriptor(outerNull, outerNull ? -1 : positions.get(i),
                            outerNull ? -1 : sizes.get(i), rowIds.get(i), addresses.get(i));
                    assertThat(result.put(keys.get(i), value)).isNull();
                }
            }
        }
        return Map.copyOf(result);
    }

    private static void verifyStableBlob(Dataset sdk, long stableId, byte[] expected) throws Exception {
        var handles = sdk.takeBlobs(List.of(stableId), BLOB);
        try {
            assertThat(handles).hasSize(1);
            verifyBlob(handles.get(0), expected);
        } finally {
            closeBlobs(handles);
        }
    }

    private static void verifyIndependentSnapshotRanges(Dataset current, Dataset historical,
            long stableId, byte[] expected) throws Exception {
        // The SDK selects the logical stable ID, not the physical address or
        // ordinal. Each historic/current BlobFile must own its independent cursor.
        var historicalHandles = historical.takeBlobs(List.of(stableId), BLOB);
        try {
            assertThat(historicalHandles).hasSize(1);
            var historic = historicalHandles.get(0);
            assertThat(historic).isNotNull();
            assertThat(historic.size()).isEqualTo(expected.length);
            var currentHandles = current.takeBlobs(List.of(stableId), BLOB);
            try {
                assertThat(currentHandles).hasSize(1);
                var live = currentHandles.get(0);
                assertThat(live).isNotNull();
                assertThat(live.size()).isEqualTo(expected.length);

                int middle = CHUNK_BYTES + 13;
                live.seek(middle);
                historic.seek(expected.length - 7L);
                assertThat(live.readUpTo(19)).containsExactly(Arrays.copyOfRange(expected, middle, middle + 19));
                assertThat(historic.tell()).isEqualTo(expected.length - 7L);
                assertThat(historic.readUpTo(7)).containsExactly(
                        Arrays.copyOfRange(expected, expected.length - 7, expected.length));
                assertThat(live.tell()).isEqualTo(middle + 19L);

                verifyRangeDigest(live, expected, middle, 2 * CHUNK_BYTES + 11);
                verifyRangeDigest(historic, expected, 1, CHUNK_BYTES + 3);
                assertThat(live.tell()).isEqualTo(middle + 2L * CHUNK_BYTES + 11);
                assertThat(historic.tell()).isEqualTo(CHUNK_BYTES + 4L);
            } finally {
                closeBlobs(currentHandles);
            }
            // Closing the newer snapshot's handle must not close the older
            // snapshot's handle. An exact end-position has no remaining bytes.
            verifyRangeDigest(historic, expected, expected.length - 63, 63);
            assertThat(historic.readUpTo(1)).isEmpty();
            verifyRangeDigest(historic, expected, 0, 31);
        } finally {
            closeBlobs(historicalHandles);
        }
    }

    private static void verifyRangeDigest(BlobFile blob, byte[] expected, int offset, int length) throws IOException {
        blob.seek(offset);
        var actualDigest = Sha256Digests.sha256();
        var expectedDigest = Sha256Digests.sha256();
        expectedDigest.update(expected, offset, length);
        int remaining = length;
        while (remaining > 0) {
            int request = Math.min(CHUNK_BYTES, remaining);
            byte[] chunk = blob.readUpTo(request);
            assertThat(chunk.length).isPositive().isLessThanOrEqualTo(request);
            remaining -= chunk.length;
            actualDigest.update(chunk);
        }
        assertThat(blob.tell()).isEqualTo((long) offset + length);
        assertThat(actualDigest.digest()).containsExactly(expectedDigest.digest());
    }

    private static void verifyBlob(BlobFile blob, byte[] expected) throws Exception {
        assertThat(blob).isNotNull();
        assertThat(blob.size()).isEqualTo(expected.length);
        var digest = Sha256Digests.sha256();
        long remaining = blob.size();
        while (remaining > 0) {
            byte[] chunk = blob.readUpTo((int) Math.min(CHUNK_BYTES, remaining));
            assertThat(chunk.length).isPositive().isLessThanOrEqualTo(CHUNK_BYTES);
            digest.update(chunk);
            remaining -= chunk.length;
            assertThat(remaining).isNotNegative();
        }
        assertThat(blob.tell()).isEqualTo(expected.length);
        assertThat(blob.readUpTo(1)).isEmpty();
        assertThat(digest.digest()).containsExactly(Sha256Digests.sha256().digest(expected));
        int offset = Math.max(0, expected.length - 16);
        blob.seek(offset);
        assertThat(blob.tell()).isEqualTo(offset);
        assertThat(blob.readUpTo(16)).containsExactly(Arrays.copyOfRange(expected, offset, expected.length));
    }

    private static void closeBlobs(List<BlobFile> handles) throws IOException {
        IOException failure = null;
        for (var handle : handles) {
            if (handle != null) {
                try {
                    handle.close();
                } catch (IOException closeFailure) {
                    if (failure == null) {
                        failure = closeFailure;
                    } else {
                        failure.addSuppressed(closeFailure);
                    }
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void qualifyStableRows(LanceFileVersion version) throws Exception {
        String uri = warehouse.resolve("stable-" + version.name() + ".lance").toString();
        try (var allocator = new RootAllocator(MAX_FIXTURE_ARROW_BYTES);
                var sdk = create(allocator, uri, scalarIpc(allocator,
                        new long[]{0, 1, 2, 3, 4, 5, 6, 7}, new long[]{0, 10, 20, 30, 40, 50, 60, 70}), version)) {
            assertThat(sdk.getFragments()).hasSize(4);
            assertThat(sdk.getFragments()).allMatch(fragment -> fragment.metadata().getRowIdMeta() != null);
            var initial = stableRows(sdk, false);
            assertThat(initial).hasSize(8);
            var mergeInput = scalarIpc(allocator, new long[]{1, 8}, new long[]{1010, 80});
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(mergeInput), allocator);
                    var stream = ArrowArrayStream.allocateNew(allocator)) {
                Data.exportArrayStream(allocator, reader, stream);
                var params = new MergeInsertParams(List.of(KEY)).withMatchedUpdateAll()
                        .withNotMatched(MergeInsertParams.WhenNotMatched.InsertAll);
                var result = sdk.mergeInsert(params, stream);
                try (var merged = result.dataset()) {
                    assertThat(result.stats().numInsertedRows()).isEqualTo(1);
                    assertThat(result.stats().numUpdatedRows()).isEqualTo(1);
                    var mergedRows = stableRows(merged, false);
                    assertThat(mergedRows.get(1L).score()).isEqualTo(1010);
                    assertThat(mergedRows.get(1L).rowId()).isEqualTo(initial.get(1L).rowId());
                    assertThat(initial.values()).noneMatch(row -> row.rowId() == mergedRows.get(8L).rowId());

                    merged.delete("key = 2");
                    merged.addColumns(new SqlExpressions.Builder().withExpression("feature", "score * 2").build(),
                            Optional.empty());
                    int fieldId = merged.getLanceSchema().fields().get(2).getId();
                    merged.alterColumns(List.of(new ColumnAlteration.Builder("feature").rename("derived").build()));
                    assertThat(merged.getLanceSchema().fields().get(2).getId()).isEqualTo(fieldId);
                    int fragments = merged.getFragments().size();
                    var before = stableRows(merged, true);
                    merged.compact(CompactionOptions.builder().withTargetRowsPerFragment(128)
                            .withMaterializeDeletions(true).withNumThreads(1).build());
                    assertThat(merged.getFragments().size()).isLessThan(fragments);
                    var after = stableRows(merged, true);
                    assertThat(after.keySet()).containsExactlyInAnyOrder(0L, 1L, 3L, 4L, 5L, 6L, 7L, 8L);
                    assertThat(after.get(1L).score()).isEqualTo(1010);
                    assertThat(after.get(1L).derived()).isEqualTo(2020);
                    assertThat(after.get(8L).score()).isEqualTo(80);
                    boolean moved = false;
                    for (var entry : after.entrySet()) {
                        var previous = before.get(entry.getKey());
                        var current = entry.getValue();
                        assertThat(current.rowId()).isEqualTo(previous.rowId());
                        assertThat(current.score()).isEqualTo(previous.score());
                        assertThat(current.derived()).isEqualTo(previous.derived());
                        assertThat(current.derived()).isEqualTo(current.score() * 2);
                        if (initial.containsKey(entry.getKey())) {
                            assertThat(current.rowId()).isEqualTo(initial.get(entry.getKey()).rowId());
                        }
                        moved |= current.address() != previous.address();
                    }
                    assertThat(moved).isTrue();
                }
            }
            try (var historical = Dataset.open(allocator, uri, new ReadOptions.Builder().setVersion(1).build())) {
                assertThat(historical.getSchema().getFields()).extracting(Field::getName).containsExactly(KEY, "score");
                assertThat(stableRows(historical, false)).isEqualTo(initial);
            }
        }
    }

    private static Map<Long, StableRow> stableRows(Dataset sdk, boolean derived) throws Exception {
        var result = new HashMap<Long, StableRow>();
        var projection = derived ? List.of(KEY, "score", "derived") : List.of(KEY, "score");
        try (var scan = sdk.newScan(new ScanOptions.Builder().columns(projection)
                .withRowId(true).withRowAddress(true).batchSize(4).build());
                var rows = scan.scanBatches()) {
            while (rows.loadNextBatch()) {
                var root = rows.getVectorSchemaRoot();
                var keys = (BigIntVector) root.getVector(KEY);
                var scores = (BigIntVector) root.getVector("score");
                var features = derived ? (BigIntVector) root.getVector("derived") : null;
                var ids = (UInt8Vector) root.getVector(ROW_ID);
                var addresses = (UInt8Vector) root.getVector(ROW_ADDRESS);
                for (int i = 0; i < root.getRowCount(); i++) {
                    var row = new StableRow(scores.get(i), derived ? features.get(i) : null, ids.get(i), addresses.get(i));
                    assertThat(result.put(keys.get(i), row)).isNull();
                }
            }
        }
        return Map.copyOf(result);
    }

    private static Dataset create(RootAllocator allocator, String uri, byte[] input, LanceFileVersion version)
            throws Exception {
        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(input), allocator);
                var stream = ArrowArrayStream.allocateNew(allocator)) {
            Data.exportArrayStream(allocator, reader, stream);
            return Dataset.create(allocator, stream, uri, new WriteParams.Builder().withDataStorageVersion(version)
                    .withEnableStableRowIds(true).withMaxRowsPerFile(2).build());
        }
    }

    private static byte[] scalarIpc(RootAllocator allocator, long[] keys, long[] scores) throws Exception {
        return ipc(allocator, ROW_SCHEMA, keys.length, root -> {
            for (int i = 0; i < keys.length; i++) {
                ((BigIntVector) root.getVector(KEY)).setSafe(i, keys[i]);
                ((BigIntVector) root.getVector("score")).setSafe(i, scores[i]);
            }
        });
    }

    private static byte[] ipc(RootAllocator allocator, Schema schema, int count,
            Consumer<VectorSchemaRoot> fill) throws Exception {
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            root.allocateNew();
            fill.accept(root);
            root.setRowCount(count);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return buffer.toByteArray();
    }

    private record BlobDescriptor(boolean outerNull, long position, long size, long rowId, long address) { }

    private record StableRow(long score, Long derived, long rowId, long address) { }
}
