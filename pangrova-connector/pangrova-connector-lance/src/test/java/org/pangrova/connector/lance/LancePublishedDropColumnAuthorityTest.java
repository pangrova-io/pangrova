package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.ipc.ScanOptions;
import com.lancedb.lance.schema.SqlExpressions;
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
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.FieldEvidence;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Physical carrier membership and stable row IDs from the official SDK. */
class LancePublishedDropColumnAuthorityTest {
    @TempDir Path warehouse;

    @Test
    void officialStableRowIdsAndPhysicalMembershipDistinguishCoLocatedAndSeparateCarrierDrop() throws Exception {
        var uri = warehouse.resolve("stable.lance");
        try (var allocator = new RootAllocator(128L * 1024 * 1024);
                var sdk = createStableRows(allocator, uri)) {
            var fields = fieldEvidence(sdk);
            var original = files(sdk, uri);
            var rows = stableRows(sdk);
            assertThat(original).hasSize(3);
            assertThat(rows).hasSize(5);
            var score = fields.stream().filter(value -> value.name().equals("score")).findFirst().orElseThrow();
            sdk.dropColumns(List.of("score"));
            LanceSchemaEvolutionCandidateProof.requireDropLineage(
                    new SourceSchemaEvolutionIntent.DropColumn(score.id(), score.name()), fields, fieldEvidence(sdk));
            assertThat(files(sdk, uri)).isEqualTo(original);
            assertThat(stableRows(sdk)).isEqualTo(rows);
            try (var historical = Dataset.open(allocator, uri.toString(),
                    new ReadOptions.Builder().setVersion(1).build())) {
                assertThat(fieldEvidence(historical)).isEqualTo(fields);
                assertThat(files(historical, uri)).isEqualTo(original);
                assertThat(stableRows(historical)).isEqualTo(rows);
            }
            sdk.addColumns(new SqlExpressions.Builder().withExpression("feature", "id*2").build(), Optional.empty());
            var extended = files(sdk, uri);
            assertThat(extended).hasSize(6);
            var extendedFields = fieldEvidence(sdk);
            sdk.dropColumns(List.of("feature"));
            assertThat(stableRows(sdk)).isEqualTo(rows);
            // The official SDK can remove a separate carrier from its new manifest. The exact membership
            // gate in the private cohort rejects this shape even though its remaining field tree is valid.
            assertThat(files(sdk, uri)).isEqualTo(original).isNotEqualTo(extended);
            var feature = extendedFields.stream().filter(value -> value.name().equals("feature"))
                    .findFirst().orElseThrow();
            LanceSchemaEvolutionCandidateProof.requireDropLineage(
                    new SourceSchemaEvolutionIntent.DropColumn(feature.id(), feature.name()),
                    extendedFields, fieldEvidence(sdk));
            try (var historical = Dataset.open(allocator, uri.toString(),
                    new ReadOptions.Builder().setVersion(3).build())) {
                assertThat(files(historical, uri)).isEqualTo(extended);
                assertThat(stableRows(historical)).isEqualTo(rows);
            }
        }
    }

    private static Dataset createStableRows(RootAllocator allocator, Path uri) throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(64, true)),
                Field.nullable("score", new ArrowType.Int(64, true))));
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            root.allocateNew();
            for (int row = 0; row < 5; row++) {
                ((BigIntVector) root.getVector("id")).setSafe(row, row + 1);
                ((BigIntVector) root.getVector("score")).setSafe(row, 10L * row);
            }
            root.setRowCount(5);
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

    private static Map<Long, Long> stableRows(Dataset sdk) throws Exception {
        var result = new TreeMap<Long, Long>();
        var options = new ScanOptions.Builder().columns(List.of("id")).withRowId(true).batchSize(2).build();
        try (var scan = sdk.newScan(options);
                var rows = scan.scanBatches()) {
            while (rows.loadNextBatch()) {
                var root = rows.getVectorSchemaRoot();
                for (int row = 0; row < root.getRowCount(); row++) {
                    long key = ((BigIntVector) root.getVector("id")).get(row);
                    long stable = ((UInt8Vector) root.getVector("_rowid")).get(row);
                    assertThat(result.put(key, stable)).isNull();
                }
            }
        }
        return Map.copyOf(result);
    }

    private static List<FieldEvidence> fieldEvidence(Dataset sdk) {
        return sdk.getLanceSchema().fields().stream().map(field -> {
            assertThat(field.getChildren()).isEmpty();
            var independent = new Field("field", field.asArrowField().getFieldType(), List.of());
            return new FieldEvidence(field.getId(), field.getParentId(), field.getName(),
                    HexFormat.of().formatHex(digest(new Schema(List.of(independent)).serializeAsMessage())));
        }).toList();
    }

    private static Map<String, String> files(Dataset sdk, Path uri) throws Exception {
        var result = new TreeMap<String, String>();
        for (var fragment : sdk.getFragments()) {
            for (var file : fragment.metadata().getFiles()) {
                try (var input = Files.newInputStream(uri.resolve("data").resolve(file.getPath()))) {
                    var digest = Sha256Digests.sha256();
                    byte[] buffer = new byte[8192];
                    int bytes;
                    while ((bytes = input.read(buffer)) != -1) {
                        digest.update(buffer, 0, bytes);
                    }
                    result.put(file.getPath(), HexFormat.of().formatHex(digest.digest()));
                }
            }
        }
        return Map.copyOf(result);
    }

    private static byte[] digest(byte[] bytes) { return Sha256Digests.sha256().digest(bytes); }
}
