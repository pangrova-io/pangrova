package org.pangrova.coordinator.indexing;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;

import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Captures an authentic snapshot-bound multi-object FLOAT32 quality corpus, not a published ANN generation. */
class IndexSelectedVectorCorpusIntegrationTest {
    static final int DIMENSION = 16;
    private static final int[] OBJECT_ROWS = {64, 96, 128, 160, 256};
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "embedding",
                    Types.ListType.ofRequired(3, Types.FloatType.get())));
    private static final SchemaTableName TABLE = new SchemaTableName("db", "vectors");

    @TempDir Path directory;

    @Test
    void retainedSelectedCorpusHasExactPhysicalRowsAndExcludesLaterCommit() throws Exception {
        exerciseCorpus(null);
    }

    void exerciseCorpus(Path exportCorpus) throws Exception {
        var conf = new Configuration();
        try (var catalog = new HadoopCatalog(conf, directory.resolve("warehouse").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "vectors"), SCHEMA);
            Map<String, List<Row>> expected = new HashMap<>();
            for (int object = 0; object < OBJECT_ROWS.length; object++) {
                append(table, object, OBJECT_ROWS[object], expected);
            }
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(conf), Set.of());
            var selected = select(connector, "retained-corpus");
            assertThat(selected.objects()).hasSize(OBJECT_ROWS.length);
            append(table, OBJECT_ROWS.length, 80, expected);
            var current = select(connector, "later-corpus");
            assertThat(current.snapshot()).isNotEqualTo(selected.snapshot());
            assertThat(current.objects()).hasSize(selected.objects().size() + 1);
            assertThat(current.objects().stream().map(DataSplit::getDataObjectId).toList())
                    .containsAll(selected.objects().stream().map(DataSplit::getDataObjectId).toList());
            var corpus = readSelected(table, selected, expected);
            assertThat(corpus).hasSize(OBJECT_ROWS.length);
            assertThat(corpus.stream().mapToLong(ObjectRows::physicalRows).sum()).isEqualTo(704);
            assertThat(corpus.stream().mapToLong(object -> object.eligible().size()).sum()).isEqualTo(660);
            // The same physical position in different immutable objects is not one retrieval identity.
            assertThat(corpus).allSatisfy(object -> assertThat(object.eligible().get(0).position()).isEqualTo(1));
            if (exportCorpus != null) {
                writeCorpus(exportCorpus, selected, corpus);
            }
        }
    }

    private static void append(Table table, int object, int rows, Map<String, List<Row>> expected) throws Exception {
        String path = table.location() + "/data/vectors-" + object + ".parquet";
        List<Row> nonNull = new ArrayList<>();
        try (var writer = Parquet.write(table.io().newOutputFile(path)).schema(SCHEMA)
                .createWriterFunc(GenericParquetWriter::create).build()) {
            var random = new Random(19_072_321L + object);
            for (int row = 0; row < rows; row++) {
                var record = GenericRecord.create(SCHEMA);
                record.setField("id", (long) object * 1000 + row);
                if (row % 17 != 0) {
                    List<Float> coordinates = new ArrayList<>(DIMENSION);
                    for (int dim = 0; dim < DIMENSION; dim++) {
                        // Exact binary fractions, clustered and unequal-sized source objects; tight ties across files.
                        coordinates.add(row % 29 == 1 ? dim * 0.125F
                                : (object % 3) * 4.0F + (random.nextInt(129) - 64) * 0.125F);
                    }
                    record.setField("embedding", coordinates);
                    nonNull.add(new Row(row, List.copyOf(coordinates)));
                }
                writer.add(record);
            }
        }
        expected.put(path, List.copyOf(nonNull));
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(rows).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build()).commit();
    }

    private record Selected(String identity, long snapshot, List<DataSplit> objects) {}

    private static Selected select(IcebergConnector connector, String queryId) throws Exception {
        var query = new TestConnectorQuery(queryId, "quality-review", "quality-review", Map.of());
        var session = query.session("cat", "db");
        var metadata = connector.getMetadata(session);
        metadata.beginQuery(query.authority());
        try {
            var selection = metadata.bindRead(session, metadata.getPhysicalTableHandle(session, TABLE));
            assertThat(selection.sourceIdentity()).isNotBlank();
            long snapshot = selection.snapshotId().orElseThrow();
            List<DataSplit> objects = new ArrayList<>();
            var planned = connector.getSplitManager().getBoundSplits(ConnectorTransactionHandle.empty(),
                    session, metadata, selection, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                while (!planned.isFinished()) {
                    for (var split : planned.getNextBatch(100)) {
                        var canonical = CanonicalConnectorSplit.from(split);
                        assertThat(canonical.getSourceSnapshot()).isEqualTo(Long.toString(snapshot));
                        assertThat(canonical.getDataObjectId()).isNotBlank();
                        assertThat(canonical.getStartOffset()).isZero();
                        assertThat(canonical.getFileDetail().getIceberg().getDeleteFilesCount()).isZero();
                        objects.add(canonical);
                    }
                }
            } finally {
                planned.close();
            }
            objects.sort(Comparator.comparing(DataSplit::getDataObjectId));
            assertThat(objects.stream().map(DataSplit::getDataObjectId)).doesNotHaveDuplicates();
            return new Selected(selection.sourceIdentity(), snapshot, List.copyOf(objects));
        } finally {
            query.seal();
            metadata.cleanupQuery(query.authority());
            query.retire();
        }
    }

    private record Row(long position, List<Float> coordinates) {}

    private record ObjectRows(String object, long physicalRows, List<Row> eligible) {}

    private static List<ObjectRows> readSelected(Table table, Selected selected,
                                                 Map<String, List<Row>> expected) throws Exception {
        List<ObjectRows> result = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (DataSplit split : selected.objects()) {
            String path = split.getDataObjectId();
            assertThat(seen.add(path)).isTrue();
            List<Row> eligible = new ArrayList<>();
            long position = 0;
            try (CloseableIterable<Record> records = Parquet.read(table.io().newInputFile(path)).project(SCHEMA)
                    .createReaderFunc(file -> GenericParquetReaders.buildReader(SCHEMA, file)).build()) {
                for (var row : records) {
                    if (row.getField("embedding") instanceof List<?> values) {
                        List<Float> coordinates = values.stream().map(Float.class::cast).toList();
                        assertThat(coordinates).hasSize(DIMENSION);
                        eligible.add(new Row(position, coordinates));
                    }
                    position++;
                }
            }
            assertThat(eligible).containsExactlyElementsOf(expected.get(path));
            result.add(new ObjectRows(path, position, List.copyOf(eligible)));
        }
        assertThat(seen).hasSize(selected.objects().size());
        return List.copyOf(result);
    }

    private static void writeCorpus(Path path, Selected selected, List<ObjectRows> corpus) throws Exception {
        try (BufferedWriter out = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            out.write("selected " + hex(selected.identity()) + " " + selected.snapshot() + " " + DIMENSION
                    + " " + corpus.size() + "\n");
            for (ObjectRows object : corpus) {
                out.write("object " + hex(object.object()) + " " + object.physicalRows()
                        + " " + object.eligible().size() + "\n");
                for (Row row : object.eligible()) {
                    out.write("row " + row.position());
                    for (float coordinate : row.coordinates()) {
                        out.write(" " + HexFormat.of().toHexDigits(Float.floatToRawIntBits(coordinate)));
                    }
                    out.write("\n");
                }
            }
        }
    }

    private static String hex(String value) {
        return HexFormat.of().formatHex(value.getBytes(StandardCharsets.UTF_8));
    }
}
