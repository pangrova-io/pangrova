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
        assertThat(bound.slice()).isEqualTo(new BlobSlice("image", 4, 29, 2, 8, 1));
        var items = bound.statement().selectQuery().queries().get(0).selectItems();
        assertThat(((ExpressionItem) items.get(1)).expression()).isInstanceOf(StructConstructor.class);
        assertThat(BlobSliceInsert.bind(bound.statement())).isEmpty();
        assertThat(BlobSliceInsert.bind(parser.parse("SELECT " + SLICE))).isEmpty();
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
