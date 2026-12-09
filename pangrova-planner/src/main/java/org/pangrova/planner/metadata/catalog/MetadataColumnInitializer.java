package org.pangrova.planner.metadata.catalog;

import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.ColumnStrategy;
import org.apache.calcite.sql2rel.InitializerContext;
import org.apache.calcite.sql2rel.NullInitializerExpressionFactory;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.types.value.ColumnValue;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Optional;
import java.util.function.Supplier;

/** Uses the exact declaration selected by the planner to expand omitted INSERT columns. */
final class MetadataColumnInitializer extends NullInitializerExpressionFactory {
    private final Supplier<ConnectorTableMetadata> declaration;

    MetadataColumnInitializer(Supplier<ConnectorTableMetadata> declaration) {
        this.declaration = declaration;
    }

    @Override
    public ColumnStrategy generationStrategy(RelOptTable table, int column) {
        ColumnStrategy implicit = super.generationStrategy(table, column);
        // SQL nullable columns without a declared literal have an implicit NULL
        // default. Mark it here so Calcite also expands explicit DEFAULT rather
        // than leaving its placeholder operator in the physical plan.
        return writeDefault(table, column).isPresent() || implicit == ColumnStrategy.NULLABLE
                ? ColumnStrategy.DEFAULT : implicit;
    }

    @Override
    public RexNode newColumnDefaultValue(RelOptTable table, int column, InitializerContext context) {
        var value = writeDefault(table, column);
        if (value.isEmpty()) return super.newColumnDefaultValue(table, column, context);
        var type = table.getRowType().getFieldList().get(column).getType();
        return context.getRexBuilder().makeLiteral(calciteValue(value.orElseThrow()), type, false);
    }

    private Optional<ColumnValue> writeDefault(RelOptTable table, int column) {
        // getRowType uses this same ordered declaration; ordinary lookups are
        // constant time even for a wide schema. Preserve name identity if Calcite
        // supplies a reordered relational declaration.
        String name = table.getRowType().getFieldList().get(column).getName();
        var columns = declaration.get().typedColumns();
        if (column < columns.size() && columns.get(column).name().equals(name)) {
            return columns.get(column).writeDefault();
        }
        return columns.stream().filter(field -> field.name().equals(name))
                .findFirst().flatMap(ConnectorTableMetadata.Column::writeDefault);
    }

    private static Object calciteValue(ColumnValue value) {
        Object raw = ColumnValue.toRaw(value);
        if (raw instanceof LocalDate date) return new DateString(date.toString());
        if (raw instanceof LocalTime time) {
            return new TimeString(time.getHour(), time.getMinute(), time.getSecond()).withNanos(time.getNano());
        }
        if (raw instanceof LocalDateTime time) {
            return new TimestampString(time.getYear(), time.getMonthValue(), time.getDayOfMonth(),
                    time.getHour(), time.getMinute(), time.getSecond()).withNanos(time.getNano());
        }
        if (raw instanceof byte[] bytes) return new ByteString(bytes);
        return raw;
    }
}
