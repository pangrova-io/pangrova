package org.pangrova.coordinator.query.task.write;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Expression;
import io.substrait.proto.Rel;
import io.substrait.proto.Type;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import java.util.ArrayList;
import java.util.List;

/** Decodes only literal integer rows and one ordinal projection. No read, filter or function is run here. */
final class InsertLiteralRows {
    private static final int MAX_CELLS = 65_536;

    private InsertLiteralRows() {}

    static List<TypedRow> decode(ByteString bytes, List<String> columns) {
        try {
            var plan = SubstraitPlanCodec.parse(bytes);
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                    || columns.isEmpty() || columns.stream().distinct().count() != columns.size()) {
                return List.of();
            }
            return decode(plan.getRelations(0).getRoot().getInput(), columns);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Quality INSERT plan is malformed", invalid);
        }
    }

    private static List<TypedRow> decode(Rel root, List<String> columns) {
        var source = root.hasProject() ? root.getProject().getInput() : root;
        var read = source.getRead();
        if (!read.hasVirtualTable() || read.hasFilter() || read.hasBestEffortFilter()
                || read.hasProjection() || read.getCommon().hasEmit()
                || read.getVirtualTable().getValuesCount() != 0) return List.of();
        var rows = read.getVirtualTable().getExpressionsList();
        var types = read.getBaseSchema().getStruct().getTypesList();
        var expressions = root.getProject().getExpressionsList();
        if (rows.isEmpty() || (long) rows.size() * (types.size() + expressions.size() + columns.size())
                > MAX_CELLS) {
            return List.of();
        }
        var mapping = SubstraitRelationLayout.describe(root).outputMapping();
        if (mapping.size() != columns.size()) return List.of();
        var result = new ArrayList<TypedRow>(rows.size());
        for (var row : rows) {
            if (row.getFieldsCount() != types.size()) return List.of();
            var fields = new ArrayList<Cell>(types.size() + expressions.size());
            for (int i = 0; i < types.size(); i++) {
                var value = literal(row.getFields(i));
                if (value == null || value.bits() != bits(types.get(i))) return List.of();
                fields.add(value);
            }
            for (var expression : expressions) {
                var value = projection(expression, fields, types.size());
                if (value == null) return List.of();
                fields.add(value);
            }
            var builder = TypedRow.builder();
            for (int i = 0; i < columns.size(); i++) {
                builder.put(columns.get(i), fields.get(mapping.get(i)).value());
            }
            result.add(builder.build());
        }
        return List.copyOf(result);
    }

    private static Cell projection(Expression expression, List<Cell> input, int width) {
        var item = expression.hasCast() ? expression.getCast().getInput() : expression;
        Cell cell;
        if (item.hasSelection()) {
            int index = item.getSelection().getDirectReference().getStructField().getField();
            if (index < 0 || index >= width
                    || !item.equals(SubstraitRelationLayout.rootFieldReference(index))) return null;
            cell = input.get(index);
        } else {
            cell = literal(item);
        }
        if (cell == null || !expression.hasCast()) return cell;
        int target = bits(expression.getCast().getType());
        return target < cell.bits() ? null : new Cell(target, cell.value());
    }

    private static Cell literal(Expression field) {
        var literal = field.getLiteral();
        if (literal.hasI64()) return new Cell(Long.SIZE, new ColumnValue.LongValue(literal.getI64()));
        if (literal.hasI32()) return new Cell(Integer.SIZE, new ColumnValue.LongValue(literal.getI32()));
        if (literal.hasNull() && bits(literal.getNull()) > 0) {
            return new Cell(bits(literal.getNull()), new ColumnValue.NullValue());
        }
        return null;
    }

    private static int bits(Type type) {
        if (type.hasI64()) return Long.SIZE;
        if (type.hasI32()) return Integer.SIZE;
        return 0;
    }

    private record Cell(int bits, ColumnValue value) {}
}
