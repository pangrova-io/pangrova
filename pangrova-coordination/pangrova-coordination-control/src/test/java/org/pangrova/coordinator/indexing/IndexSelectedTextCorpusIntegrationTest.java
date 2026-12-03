package org.pangrova.coordinator.indexing;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.protocol.v2.DataSplit;

import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Real selected multi-file text rows for a filter-before-Top-K independent component oracle. */
class IndexSelectedTextCorpusIntegrationTest {
    private static final int[] OBJECT_ROWS = {96, 128, 160};
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "category", Types.StringType.get()),
            Types.NestedField.optional(3, "body", Types.StringType.get()));
    private static final SchemaTableName TABLE = new SchemaTableName("db", "documents");

    @TempDir Path directory;

    @Test
    void selectedTextCorpusRetainsFullStatisticsPopulationAndIndependentEligibility() throws Exception {
        exerciseCorpus(null);
    }

    void exerciseCorpus(Path exportCorpus) throws Exception {
        var conf = new Configuration();
        try (var catalog = new HadoopCatalog(conf, directory.resolve("warehouse").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "documents"), SCHEMA);
            Map<String, List<Document>> expected = new HashMap<>();
            for (int object = 0; object < OBJECT_ROWS.length; object++) {
                append(table, object, OBJECT_ROWS[object], false, expected);
            }
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(conf), Set.of());
            var selected = SelectedIcebergCorpus.capture(connector, TABLE, "selected-text-corpus");
            append(table, OBJECT_ROWS.length, 80, false, expected);
            var later = SelectedIcebergCorpus.capture(connector, TABLE, "later-text-corpus");
            assertThat(later.snapshot()).isNotEqualTo(selected.snapshot());
            assertThat(later.objects()).hasSize(selected.objects().size() + 1);
            assertThat(later.objects().stream().map(DataSplit::getDataObjectId).toList())
                    .containsAll(selected.objects().stream().map(DataSplit::getDataObjectId).toList());
            var corpus = readSelected(table, selected, expected);
            assertThat(corpus).hasSize(3);
            assertThat(corpus.stream().mapToLong(ObjectDocuments::physicalRows).sum()).isEqualTo(384);
            assertThat(corpus.stream().mapToLong(object -> object.documents().size()).sum()).isEqualTo(353);
            assertThat(corpus.stream().flatMap(object -> object.documents().stream()).filter(Document::eligible).count())
                    .isPositive().isLessThan(353L);
            if (exportCorpus != null) {
                writeCorpus(exportCorpus, selected, corpus);
            }
        }
    }

    @Test
    void selectedTextCorpusEvolutionIncludesRetainedNewRemovedAndEmptyFiles() throws Exception {
        exerciseEvolution(null);
    }

    void exerciseEvolution(Path exportDirectory) throws Exception {
        var conf = new Configuration();
        try (var catalog = new HadoopCatalog(conf, directory.resolve("warehouse").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "documents"), SCHEMA);
            Map<String, List<Document>> expected = new HashMap<>();
            for (int object = 0; object < OBJECT_ROWS.length; object++) {
                append(table, object, OBJECT_ROWS[object], false, expected);
            }
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(conf), Set.of());
            var before = SelectedIcebergCorpus.capture(connector, TABLE, "before-text-evolution");
            var oldCorpus = readSelected(table, before, expected);
            String removed = before.objects().get(0).getDataObjectId();
            append(table, 3, 80, false, expected);
            append(table, 4, 32, true, expected);
            table.newDelete().deleteFile(removed).validateFilesExist().commit();
            var target = SelectedIcebergCorpus.capture(connector, TABLE, "target-text-evolution");
            var targetCorpus = readSelected(table, target, expected);
            assertThat(target.snapshot()).isNotEqualTo(before.snapshot());
            assertThat(oldCorpus).hasSize(3);
            assertThat(targetCorpus).hasSize(4);
            assertThat(targetCorpus.stream().map(ObjectDocuments::object).toList())
                    .doesNotContain(removed).containsAll(oldCorpus.stream().skip(1).map(ObjectDocuments::object)
                            .toList());
            assertThat(targetCorpus.stream().filter(object -> object.documents().isEmpty()).toList())
                    .singleElement().satisfies(object -> assertThat(object.physicalRows()).isEqualTo(32));
            assertThat(targetCorpus.stream().mapToLong(object -> object.documents().size()).sum())
                    .isEqualTo(338);
            if (exportDirectory != null) {
                writeCorpus(exportDirectory.resolve("before-text-corpus.txt"), before, oldCorpus);
                writeCorpus(exportDirectory.resolve("target-text-corpus.txt"), target, targetCorpus);
            }
        }
    }

    private static void append(Table table, int object, int rows, boolean nullBodies,
                               Map<String, List<Document>> expected) throws Exception {
        String path = table.location() + "/data/documents-" + object + ".parquet";
        List<Document> documents = new ArrayList<>();
        try (var writer = Parquet.write(table.io().newOutputFile(path)).schema(SCHEMA)
                .createWriterFunc(GenericParquetWriter::create).build()) {
            for (int row = 0; row < rows; row++) {
                var record = GenericRecord.create(SCHEMA);
                long id = (long) object * 1000 + row;
                String category = row % 17 == 0 ? null : row % 7 == 1 ? "keep" : "drop";
                String text = nullBodies ? null : body(row, object);
                record.setField("id", id);
                record.setField("category", category);
                record.setField("body", text);
                if (text != null) {
                    documents.add(new Document(row, text, eligible(id, category)));
                }
                writer.add(record);
            }
        }
        expected.put(path, List.copyOf(documents));
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(rows).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build()).commit();
    }

    private static String body(int row, int object) {
        if (row % 13 == 0) {
            return null;
        }
        if (row % 19 == 0) {
            return "";
        }
        if (row % 7 == 1) {
            return row % 3 == 0 ? "alpha beta common" : "alpha common";
        }
        return switch ((row + object) % 4) {
            case 0 -> "alpha alpha alpha alpha beta gamma common delta";
            case 1 -> "beta gamma common";
            case 2 -> "alpha beta gamma common delta epsilon zeta eta theta";
            default -> "alpha alpha alpha";
        };
    }

    // Independently computed SQL WHERE category = 'keep' AND id >= 4 over actual stored values.
    // A NULL category is UNKNOWN, hence not eligible. Retrieval's positive MATCH is evaluated separately.
    private static boolean eligible(long id, String category) {
        return id >= 4 && "keep".equals(category);
    }

    private record Document(long position, String text, boolean eligible) {}

    private record ObjectDocuments(String object, long physicalRows, List<Document> documents) {}

    private static List<ObjectDocuments> readSelected(Table table, SelectedIcebergCorpus selected,
                                                      Map<String, List<Document>> expected) throws Exception {
        List<ObjectDocuments> result = new ArrayList<>();
        for (DataSplit split : selected.objects()) {
            String path = split.getDataObjectId();
            List<Document> documents = new ArrayList<>();
            long position = 0;
            try (CloseableIterable<Record> records = Parquet.read(table.io().newInputFile(path)).project(SCHEMA)
                    .createReaderFunc(file -> GenericParquetReaders.buildReader(SCHEMA, file)).build()) {
                for (var row : records) {
                    if (row.getField("body") instanceof String text) {
                        var category = (String) row.getField("category");
                        var id = (Long) row.getField("id");
                        documents.add(new Document(position, text, eligible(id, category)));
                    }
                    position++;
                }
            }
            assertThat(documents).containsExactlyElementsOf(expected.get(path));
            result.add(new ObjectDocuments(path, position, List.copyOf(documents)));
        }
        return List.copyOf(result);
    }

    private static void writeCorpus(Path path, SelectedIcebergCorpus selected, List<ObjectDocuments> corpus)
            throws Exception {
        try (BufferedWriter out = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            out.write("selected " + hex(selected.identity()) + " " + selected.snapshot() + " " + corpus.size() + "\n");
            for (ObjectDocuments object : corpus) {
                out.write("object " + hex(object.object()) + " " + object.physicalRows()
                        + " " + object.documents().size() + "\n");
                for (Document document : object.documents()) {
                    out.write("document " + document.position() + " " + (document.eligible() ? 1 : 0) + " "
                            + (document.text().isEmpty() ? "-" : hex(document.text())) + "\n");
                }
            }
        }
    }

    private static String hex(String value) {
        return HexFormat.of().formatHex(value.getBytes(StandardCharsets.UTF_8));
    }
}
