package org.pangrova.coordinator.query.execution;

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

/** Bind a single logical slice in a literal-row INSERT. No storage identity comes from SQL. */
record BlobSliceInsert(InsertSelectStatement statement, BlobSlice slice) {
    static Optional<BlobSliceInsert> bind(Statement statement) {
        if (!(statement instanceof InsertSelectStatement insert)) return Optional.empty();
        var set = insert.selectQuery();
        if (set.queries().size() != 1) return Optional.empty();
        var query = set.queries().get(0);
        var items = new ArrayList<>(query.selectItems());
        BlobSlice slice = null;
        for (int i = 0; i < items.size(); i++) {
            if (items.get(i) instanceof ExpressionItem item && item.expression() instanceof FunctionCall call
                    && call.name().parts().size() == 1 && call.name().parts().get(0).equalsIgnoreCase("blob_slice")) {
                if (slice != null || call.distinct() || call.filter().isPresent()
                        || (call.arguments().size() != 3 && call.arguments().size() != 5)
                        || !(call.arguments().get(0) instanceof Literal name)
                        || !(name.value() instanceof LiteralValue.StringValue column)) {
                    throw new IllegalArgumentException(
                            "Expected one BLOB_SLICE(column, version, row[, offset, length])");
                }
                long version = integer(call, 1);
                long rowId = integer(call, 2);
                slice = call.arguments().size() == 3 ? new BlobSlice(column.value(), version, rowId, i)
                        : new BlobSlice(column.value(), version, rowId, integer(call, 3), integer(call, 4), i);
                items.set(i, new ExpressionItem(new StructConstructor(List.of(
                        emptyField("data", BaseType.VARBINARY), emptyField("uri", BaseType.VARCHAR))), item.alias()));
            }
        }
        if (slice == null) return Optional.empty();
        if (insert.overwrite() || insert.columns().isPresent() || !set.orderBy().isEmpty()
                || set.limit().isPresent() || set.offset().isPresent() || !singleton(query)) {
            throw new IllegalArgumentException("BLOB_SLICE requires one unfiltered literal INSERT in table order");
        }
        for (int i = 0; i < items.size(); i++) {
            if (i != slice.ordinal() && !literal(items.get(i))) {
                throw new IllegalArgumentException("Other BLOB_SLICE inputs must be literals or cast literals");
            }
        }
        var row = new Query(false, items, query.from(), query.joins(), query.where(), query.groupBy(), query.having(),
                query.qualify(), query.windowDefinitions(), query.orderBy(), query.rerankBy(), query.limit(),
                query.offset());
        return Optional.of(new BlobSliceInsert(new InsertSelectStatement(insert.tableName(), insert.columns(),
                false, new SetQuery(List.of(row))), slice));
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
