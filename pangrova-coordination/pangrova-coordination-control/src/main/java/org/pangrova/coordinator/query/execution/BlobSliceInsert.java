package org.pangrova.coordinator.query.execution;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.SelectItem;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.expression.FunctionCall;
import org.pangrova.parser.api.ast.expression.StructConstructor;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.api.enums.BaseType;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobSlice;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;

/** Bind a single logical slice in a literal-row INSERT. No storage identity comes from SQL. */
record BlobSliceInsert(InsertSelectStatement statement, Optional<BlobSlice> slice, Optional<StageFile> file) {
    record StageFile(QualifiedTableName source, String field, long version, UUID publicationId, int ordinal) {}

    BlobSliceInsert {
        if (slice.isPresent() == file.isPresent()) throw new IllegalArgumentException("Expected one Blob source");
    }

    private static StageFile stageFile(FunctionCall call, int ordinal) {
        var table = string(call, 0).split("\\.", -1);
        var field = string(call, 1);
        long version = integer(call, 2);
        var id = string(call, 3);
        if (table.length != 3 || !identifier(table[0]) || !identifier(table[1]) || !identifier(table[2])
                || !identifier(field) || version <= 0
                || !id.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")) {
            throw new IllegalArgumentException("Expected a qualified managed FILE field, version and publication UUID");
        }
        return new StageFile(new QualifiedTableName(table[0], table[1], table[2]), field, version,
                UUID.fromString(id), ordinal);
    }

    private static boolean identifier(String component) {
        return component.matches("[a-z_][a-z0-9_]{0,127}");
    }

    private static String string(FunctionCall call, int index) {
        if (call.arguments().get(index) instanceof Literal arg
                && arg.value() instanceof LiteralValue.StringValue value) return value.value();
        throw new IllegalArgumentException("BLOB_SLICE requires literal identifiers");
    }

    static Optional<BlobSliceInsert> bind(Statement statement) {
        if (!(statement instanceof InsertSelectStatement insert)) return Optional.empty();
        var set = insert.selectQuery();
        if (set.queries().size() != 1) return Optional.empty();
        var query = set.queries().get(0);
        var items = new ArrayList<>(query.selectItems());
        BlobSlice slice = null;
        StageFile file = null;
        for (int i = 0; i < items.size(); i++) {
            if (items.get(i) instanceof ExpressionItem item && item.expression() instanceof FunctionCall call
                    && call.name().parts().size() == 1 && call.name().parts().get(0).equalsIgnoreCase("blob_slice")) {
                if (slice != null || file != null || call.distinct() || call.filter().isPresent()) {
                    throw new IllegalArgumentException("Expected one unfiltered BLOB_SLICE");
                }
                if (call.arguments().size() == 4) {
                    file = stageFile(call, i);
                } else if (call.arguments().size() == 3 || call.arguments().size() == 5
                        || call.arguments().size() == 6) {
                    boolean external = call.arguments().size() == 6;
                    if (external && !"external".equals(string(call, 5))) {
                        throw new IllegalArgumentException("BLOB_SLICE reference mode must be 'external'");
                    }
                    var column = string(call, 0);
                    long version = integer(call, 1);
                    long rowId = integer(call, 2);
                    slice = call.arguments().size() == 3 ? new BlobSlice(column, version, rowId, i)
                            : new BlobSlice(column, version, rowId, integer(call, 3),
                                    OptionalLong.of(integer(call, 4)), i, external);
                } else {
                    throw new IllegalArgumentException("Invalid BLOB_SLICE argument count");
                }
                items.set(i, new ExpressionItem(new StructConstructor(List.of(
                        emptyField("data", BaseType.VARBINARY), emptyField("uri", BaseType.VARCHAR))), item.alias()));
            }
        }
        if (slice == null && file == null) return Optional.empty();
        int ordinal = file == null ? slice.ordinal() : file.ordinal();
        if (insert.overwrite() || insert.columns().isPresent() || !set.orderBy().isEmpty()
                || set.limit().isPresent() || set.offset().isPresent() || !singleton(query)) {
            throw new IllegalArgumentException("BLOB_SLICE requires one unfiltered literal INSERT in table order");
        }
        for (int i = 0; i < items.size(); i++) {
            if (i != ordinal && !literal(items.get(i))) {
                throw new IllegalArgumentException("Other BLOB_SLICE inputs must be literals or cast literals");
            }
        }
        var row = new Query(false, items, query.from(), query.joins(), query.where(), query.groupBy(), query.having(),
                query.qualify(), query.windowDefinitions(), query.orderBy(), query.rerankBy(), query.limit(),
                query.offset());
        return Optional.of(new BlobSliceInsert(new InsertSelectStatement(insert.tableName(), insert.columns(),
                false, new SetQuery(List.of(row))), Optional.ofNullable(slice), Optional.ofNullable(file)));
    }

    /** The selected FILE replaces exactly one empty Blob in a single source-free target-ordered row. */
    static int retainedFileOrdinal(Statement statement) {
        if (!(statement instanceof InsertSelectStatement insert) || insert.overwrite()
                || insert.columns().isPresent() || insert.selectQuery().queries().size() != 1
                || !insert.selectQuery().orderBy().isEmpty() || insert.selectQuery().limit().isPresent()
                || insert.selectQuery().offset().isPresent() || !singleton(insert.selectQuery().queries().get(0))) {
            throw new IllegalArgumentException("Retained FILE requires one literal INSERT SELECT");
        }
        var items = insert.selectQuery().queries().get(0).selectItems();
        var placeholder = new StructConstructor(List.of(
                emptyField("data", BaseType.VARBINARY), emptyField("uri", BaseType.VARCHAR)));
        int ordinal = -1;
        for (int i = 0; i < items.size(); i++) {
            if (literal(items.get(i))) continue;
            if (ordinal >= 0 || !(items.get(i) instanceof ExpressionItem item)
                    || !placeholder.equals(item.expression())) {
                throw new IllegalArgumentException("Retained FILE requires exactly one payload-free Blob");
            }
            ordinal = i;
        }
        if (ordinal < 0) throw new IllegalArgumentException("Retained FILE requires its Blob placeholder");
        return ordinal;
    }

    private static boolean singleton(Query query) {
        return !query.distinct() && query.from().isEmpty() && query.joins().isEmpty() && query.where().isEmpty()
                && query.groupBy().isEmpty() && query.having().isEmpty() && query.qualify().isEmpty()
                && query.windowDefinitions().isEmpty() && query.orderBy().isEmpty() && query.rerankBy().isEmpty()
                && query.limit().isEmpty() && query.offset().isEmpty();
    }

    private static boolean literal(SelectItem item) {
        return item instanceof ExpressionItem expression && (expression.expression() instanceof Literal
                || expression.expression() instanceof CastExpression cast && cast.operand() instanceof Literal);
    }

    private static long integer(FunctionCall call, int position) {
        if (call.arguments().get(position) instanceof Literal literal
                && literal.value() instanceof LiteralValue.IntegerValue value) return value.value();
        throw new IllegalArgumentException("BLOB_SLICE coordinates require integer literals");
    }

    private static StructConstructor.Field emptyField(String name, BaseType type) {
        return new StructConstructor.Field(Optional.of(name),
                new CastExpression(Literal.ofNull(), new DataTypeSpec.PrimitiveType(type, OptionalInt.empty())));
    }
}
