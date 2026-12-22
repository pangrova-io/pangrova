package org.pangrova.coordinator.query.execution;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.expression.StructConstructor;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobSlice;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class BlobSliceInsertTest {
    private static final String INSERT = "INSERT INTO lake.db.frames SELECT ";
    private static final String SLICE = "BLOB_SLICE('image', 4, 29, 2, 8)";
    private final AntlrSqlParser parser = new AntlrSqlParser();

    @Test
    void replacesOnlyTheSliceAndPreservesTheDestinationOrdinal() {
        var bound = BlobSliceInsert.bind(parser.parse(INSERT + "CAST(5 AS BIGINT), " + SLICE)).orElseThrow();
        assertThat(bound.slice().orElseThrow()).isEqualTo(new BlobSlice("image", 4, 29, 2, 8, 1));
        var items = bound.statement().selectQuery().queries().get(0).selectItems();
        assertThat(((ExpressionItem) items.get(1)).expression()).isInstanceOf(StructConstructor.class);
        assertThat(BlobSliceInsert.bind(bound.statement())).isEmpty();
        assertThat(BlobSliceInsert.bind(parser.parse("SELECT " + SLICE))).isEmpty();
    }

    @Test
    void onlyLiteralExternalCanSelectAReference() {
        String prefix = INSERT + "1, BLOB_SLICE('image', 4, 29, 2, 8, ";
        var bound = BlobSliceInsert.bind(parser.parse(prefix + "'external')")).orElseThrow();
        assertThat(bound.slice().orElseThrow()).isEqualTo(
                new BlobSlice("image", 4, 29, 2, java.util.OptionalLong.of(8), 1, true));
        for (String mode : List.of("'s3://bucket/key'", "'https://example.org'", "NULL", "mode", "true")) {
            var statement = parser.parse(prefix + mode + ")");
            assertThatIllegalArgumentException().isThrownBy(() -> BlobSliceInsert.bind(statement));
        }
    }

    @Test
    void wholeValueHasNoCallerSuppliedLength() {
        var whole = "BLOB_SLICE('image', 4, 29)";
        var bound = BlobSliceInsert.bind(parser.parse(INSERT + "1, " + whole)).orElseThrow();
        assertThat(bound.slice().orElseThrow()).isEqualTo(new BlobSlice("image", 4, 29, 1));
        assertThat(bound.slice().orElseThrow().requestedLength()).isEmpty();
        assertThat(BlobSliceInsert.bind(parser.parse("SELECT " + whole))).isEmpty();
        for (String invalid : List.of(whole + ", " + SLICE, whole + " FROM frames", "BLOB_SLICE('image', 4, 29, 0)",
                "BLOB_SLICE('image', 4, NULL)", "BLOB_SLICE('image', 0, 29)", "BLOB_SLICE('image', 4, 29 + 1)")) {
            var statement = parser.parse(INSERT + invalid);
            assertThatIllegalArgumentException().isThrownBy(() -> BlobSliceInsert.bind(statement));
        }
    }

    @Test
    void retainedFileAllowsOnlyOneTypedEmptyBlobAndNoOtherSources() {
        String slot = "ROW(data => CAST(NULL AS VARBINARY), uri => CAST(NULL AS VARCHAR))";
        var parsed = parser.parse(INSERT + "CAST(4 AS BIGINT), " + slot);
        assertThat(BlobSliceInsert.retainedFileOrdinal(parsed)).isOne();
        for (var expression : List.of("1", SLICE, slot + ", " + slot, "1 + 2, " + slot, slot + " FROM frames",
                slot + " WHERE false", slot + " UNION ALL SELECT " + slot,
                slot.replace("CAST(NULL AS VARBINARY)", "X'01'"),
                slot.replace("CAST(NULL AS VARCHAR)", "'https://example.invalid/object'"))) {
            var invalid = parser.parse(INSERT + expression);
            assertThatIllegalArgumentException().isThrownBy(() -> BlobSliceInsert.retainedFileOrdinal(invalid));
        }
    }

    @Test
    void fileSelectionAdmitsOnlyOneQualifiedPublishedIdentityAndNoLocator() {
        String id = "e4ce7bae-cc1d-4486-bfe8-032d418fa49d";
        String file = "BLOB_SLICE('lake.db.source_files', 'attachment', 3, '" + id + "')";
        var bound = BlobSliceInsert.bind(parser.parse(INSERT + "CAST(1 AS BIGINT), " + file)).orElseThrow();
        assertThat(bound.slice()).isEmpty();
        var selection = bound.file().orElseThrow();
        assertThat(selection.source()).isEqualTo(
                new org.pangrova.connector.api.metadata.table.QualifiedTableName("lake", "db", "source_files"));
        assertThat(selection.field()).isEqualTo("attachment");
        assertThat(selection.publicationId()).isEqualTo(java.util.UUID.fromString(id));
        assertThat(selection.version()).isEqualTo(3);
        assertThat(selection.ordinal()).isOne();
        assertThat(BlobSliceInsert.retainedFileOrdinal(bound.statement())).isOne();
        for (String invalid : List.of(file.replace(id, "s3://bucket/object"), file.replace(id, "1-2-3-4-5"),
                file.replace("lake.db.source_files", "db.source_files"),
                file.replace("lake.db.source_files", "lake..source_files"),
                file.replace("attachment", "*"), file.replace("attachment", "uri.path"),
                file.replace(" 3,", " 0,"), file.replace(" 3,", " 2 + 1,"),
                file.replace(" 3,", " NULL,"), file.replace("'" + id + "'", "publication_id"),
                file + " FROM files", file + " WHERE true", file + " LIMIT 1",
                file + ", " + file, file + ", " + SLICE, SLICE + ", " + file)) {
            var statement = parser.parse(INSERT + "1, " + invalid);
            assertThatIllegalArgumentException().isThrownBy(() -> BlobSliceInsert.bind(statement));
        }
    }

    @Test
    void rejectsAmbiguousOrUnboundedCopies() {
        for (var expressions : List.of("1, " + SLICE + " FROM frames", "1, " + SLICE + " WHERE false",
                SLICE + ", " + SLICE, "1 + 2, " + SLICE, "BLOB_SLICE('image', 4, 29, 2, 0)",
                "BLOB_SLICE('image', 4, 29, 9223372036854775807, 8)", "BLOB_SLICE(image, 4, 29, 2, 8)",
                "BLOB_SLICE('image', 4, 29, 2, 8 + 1)")) {
            var parsed = parser.parse(INSERT + expressions);
            assertThatIllegalArgumentException().isThrownBy(() -> BlobSliceInsert.bind(parsed));
        }
    }
}
