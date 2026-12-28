package org.pangrova.protocol.substrait;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Expression;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.Rel;
import io.substrait.proto.SetRel;
import io.substrait.proto.Type;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

/** Proves a closed append from typed literals, projections and duplicate-preserving unions. */
@Internal
public final class InsertLiteralRows {
    private static final int MAX_CELLS = 65_536;
    private static final int MAX_TEXT_UNITS = 1024 * 1024;
    private static final int DECIMAL_BYTES = 16;

    private static final int MAX_DEPTH = 32;
    private int remaining = MAX_CELLS;

    private InsertLiteralRows() {}

    /** Returns the bounded literal rows, or an empty result when a closed append cannot be proven. */
    public static List<TypedRow> decode(ByteString bytes, List<String> columns) {
        try {
            var plan = SubstraitPlanCodec.parse(bytes);
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                    || columns.isEmpty() || columns.stream().distinct().count() != columns.size()) {
                return List.of();
            }
            return new InsertLiteralRows().output(plan.getRelations(0).getRoot().getInput(), columns);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("INSERT plan is malformed", invalid);
        }
    }

    private List<TypedRow> output(Rel root, List<String> columns) {
        var rows = decode(root, 1);
        if (rows.isEmpty() || rows.get(0).size() != columns.size()
                || (!root.hasProject() && !reserve(rows.size(), columns.size()))) return List.of();
        // Retain the protocol owner's full type and layout validation after bounding the tree.
        var types = SubstraitRelationLayout.describe(root).outputSchema().getStruct().getTypesList();
        if (types.size() != columns.size()) return List.of();
        for (int i = 0; i < types.size(); i++) {
            if (!rows.get(0).get(i).shape().equals(shape(types.get(i)))) return List.of();
        }
        var result = new ArrayList<TypedRow>(rows.size());
        int textBudget = MAX_TEXT_UNITS;
        for (var row : rows) {
            var builder = TypedRow.builder();
            for (int i = 0; i < columns.size(); i++) {
                var value = row.get(i).value();
                if (value instanceof ColumnValue.StringValue text) {
                    textBudget -= text.value().length();
                    if (textBudget < 0) return List.of();
                }
                builder.put(columns.get(i), value);
            }
            result.add(builder.build());
        }
        return List.copyOf(result);
    }

    // One budget for the entire issued plan. An unproven branch invalidates every sibling.
    private boolean reserve(int rows, int width) {
        long cells = (long) rows * Math.max(1, width);
        if (cells > remaining) return false;
        remaining -= (int) cells;
        return true;
    }

    private List<List<Cell>> decode(Rel rel, int depth) {
        if (depth > MAX_DEPTH) return List.of();
        if (rel.hasSet()) return union(rel.getSet(), depth);
        if (rel.hasProject()) return project(rel.getProject(), depth);
        var read = rel.getRead();
        if (!read.hasVirtualTable() || read.hasFilter() || read.hasBestEffortFilter()
                || read.hasProjection() || read.getCommon().hasEmit()
                || read.getVirtualTable().getValuesCount() != 0) return List.of();
        var rows = read.getVirtualTable().getExpressionsList();
        var types = read.getBaseSchema().getStruct().getTypesList();
        if (!reserve(rows.size(), types.size())) return List.of();
        var result = new ArrayList<List<Cell>>(rows.size());
        for (var row : rows) {
            if (row.getFieldsCount() != types.size()) return List.of();
            var fields = new ArrayList<Cell>(types.size());
            for (int i = 0; i < types.size(); i++) {
                var value = literal(row.getFields(i));
                if (value == null || !value.shape().equals(shape(types.get(i)))) return List.of();
                fields.add(value);
            }
            result.add(fields);
        }
        return result;
    }

    private List<List<Cell>> union(SetRel set, int depth) {
        if (set.getOp() != SetRel.SetOp.SET_OP_UNION_ALL || set.getInputsCount() < 2
                || set.getCommon().hasEmit()) return List.of();
        var result = new ArrayList<List<Cell>>();
        List<Shape> expected = null;
        for (var branch : set.getInputsList()) {
            var rows = decode(branch, depth + 1);
            if (rows.isEmpty()) return List.of();
            var shape = rows.get(0).stream().map(Cell::shape).toList();
            if (expected != null && !expected.equals(shape)) return List.of();
            expected = shape;
            result.addAll(rows);
        }
        return result;
    }

    private List<List<Cell>> project(ProjectRel project, int depth) {
        var rows = decode(project.getInput(), depth + 1);
        if (rows.isEmpty() || !reserve(rows.size(), project.getExpressionsCount())) return List.of();
        int width = rows.get(0).size();
        var mapping = SubstraitRelationLayout.outputMapping(
                project.getCommon(), width + project.getExpressionsCount());
        if (!reserve(rows.size(), mapping.size())) return List.of();
        var output = new ArrayList<List<Cell>>(rows.size());
        for (var row : rows) {
            var fields = new ArrayList<>(row);
            for (var expression : project.getExpressionsList()) {
                var value = projection(expression, row, width);
                if (value == null) return List.of();
                fields.add(value);
            }
            output.add(mapping.stream().map(fields::get).toList());
        }
        return output;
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
        var target = shape(expression.getCast().getType());
        if (target == null || !target.accepts(cell.shape())) return null;
        return new Cell(target, cell.value());
    }

    private static Cell literal(Expression field) {
        var literal = field.getLiteral();
        if (literal.getTypeVariationReference() != 0) return null;
        if (literal.hasI64()) return integer(Long.SIZE, literal.getI64());
        if (literal.hasI32()) return integer(Integer.SIZE, literal.getI32());
        if (literal.hasI16()) {
            return smallInteger(literal.getI16(), Short.SIZE, Short.MIN_VALUE, Short.MAX_VALUE);
        }
        if (literal.hasI8()) {
            return smallInteger(literal.getI8(), Byte.SIZE, Byte.MIN_VALUE, Byte.MAX_VALUE);
        }
        if (literal.hasString()) return new Cell(Shape.TEXT, new ColumnValue.StringValue(literal.getString()));
        if (literal.hasBoolean()) return new Cell(Shape.BOOLEAN, new ColumnValue.BooleanValue(literal.getBoolean()));
        if (literal.hasDecimal()) return decimal(literal.getDecimal());
        if (!literal.hasNull()) return null;
        var type = shape(literal.getNull());
        return type == null ? null : new Cell(type, new ColumnValue.NullValue());
    }

    private static Cell smallInteger(int value, int width, int minimum, int maximum) {
        // Substrait carries both i8 and i16 in a signed int32. Match Native before widening.
        if (value < minimum || value > maximum) {
            throw new IllegalArgumentException("Quality INSERT literal exceeds its declared signed width");
        }
        return integer(width, value);
    }

    private static Cell integer(int width, long value) {
        return new Cell(Shape.integer(width), new ColumnValue.LongValue(value));
    }

    private static Cell decimal(Expression.Literal.Decimal decimal) {
        var type = Shape.decimal(decimal.getPrecision(), decimal.getScale());
        if (decimal.getValue().size() != DECIMAL_BYTES) {
            throw new IllegalArgumentException("Quality INSERT requires a signed 128-bit decimal");
        }
        // Substrait encodes the signed unscaled value little-endian. BigInteger expects big-endian.
        var bytes = new byte[DECIMAL_BYTES];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = decimal.getValue().byteAt(bytes.length - i - 1);
        }
        var value = new BigDecimal(new BigInteger(bytes), type.scale());
        if (value.precision() > type.width()) {
            throw new IllegalArgumentException("Quality INSERT decimal exceeds its declared precision");
        }
        return new Cell(type, new ColumnValue.DecimalValue(value));
    }

    private static Shape shape(Type type) {
        return switch (type.getKindCase()) {
            case I64 -> type.getI64().getTypeVariationReference() == 0 ? Shape.integer(Long.SIZE) : null;
            case I32 -> type.getI32().getTypeVariationReference() == 0 ? Shape.integer(Integer.SIZE) : null;
            case I16 -> type.getI16().getTypeVariationReference() == 0 ? Shape.integer(Short.SIZE) : null;
            case I8 -> type.getI8().getTypeVariationReference() == 0 ? Shape.integer(Byte.SIZE) : null;
            case STRING -> type.getString().getTypeVariationReference() == 0 ? Shape.TEXT : null;
            case BOOL -> type.getBool().getTypeVariationReference() == 0 ? Shape.BOOLEAN : null;
            case DECIMAL -> type.getDecimal().getTypeVariationReference() == 0
                    ? Shape.decimal(type.getDecimal().getPrecision(), type.getDecimal().getScale()) : null;
            default -> null;
        };
    }

    private record Shape(Class<? extends ColumnValue> kind, int width, int scale) {
        private static final Shape TEXT = new Shape(ColumnValue.StringValue.class, 0, 0);
        private static final Shape BOOLEAN = new Shape(ColumnValue.BooleanValue.class, 0, 0);

        private static Shape integer(int bits) { return new Shape(ColumnValue.LongValue.class, bits, 0); }

        private static Shape decimal(int precision, int scale) {
            var declared = new DecimalType(precision, scale);
            return new Shape(ColumnValue.DecimalValue.class, declared.precision(), declared.scale());
        }

        private boolean accepts(Shape input) {
            return kind == input.kind && scale == input.scale && width >= input.width;
        }
    }

    private record Cell(Shape shape, ColumnValue value) {}
}
