package org.pangrova.connector.paimon.scan;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.ColumnMapping;
import org.pangrova.connector.api.metadata.table.TypePromotion;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.RowType;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Extracts partition values and schema evolution metadata from Paimon splits.
 */
@Internal
public final class PaimonPartitionExtractor {

    private PaimonPartitionExtractor() {}

    // ── Partition value extraction (R12.3, R12.4) ──

    /**
     * Extracts partition column values from a Paimon SDK Split.
     *
     * @return partition column name → string value map; empty if not partitioned
     */
    public static Map<String, String> extractPartitionValues(Split split, Table table) {
        List<String> partitionKeys = table.partitionKeys();
        if (partitionKeys.isEmpty() || !(split instanceof DataSplit dataSplit)) {
            return Map.of();
        }

        BinaryRow partitionRow = dataSplit.partition();
        if (partitionRow == null || partitionRow.getFieldCount() == 0) {
            return Map.of();
        }

        return buildPartitionMap(partitionKeys, partitionRow, table.rowType());
    }

    private static Map<String, String> buildPartitionMap(
            List<String> partitionKeys, BinaryRow partitionRow, RowType rowType) {
        Map<String, String> values = new LinkedHashMap<>();
        for (int i = 0; i < partitionKeys.size(); i++) {
            String partitionKey = partitionKeys.get(i);
            if (i < partitionRow.getFieldCount() && !partitionRow.isNullAt(i)) {
                String value = extractFieldValue(partitionRow, i, rowType, partitionKey);
                if (value != null) {
                    values.put(partitionKey, value);
                }
            }
        }
        return Map.copyOf(values);
    }

    private static String extractFieldValue(
            BinaryRow row, int index, RowType rowType, String fieldName) {
        DataField field = findField(rowType, fieldName);
        if (field == null) {
            return row.getString(index).toString();
        }
        return switch (field.type().getTypeRoot()) {
            case INTEGER -> String.valueOf(row.getInt(index));
            case BIGINT -> String.valueOf(row.getLong(index));
            case SMALLINT -> String.valueOf(row.getShort(index));
            case TINYINT -> String.valueOf(row.getByte(index));
            case FLOAT -> String.valueOf(row.getFloat(index));
            case DOUBLE -> String.valueOf(row.getDouble(index));
            case BOOLEAN -> String.valueOf(row.getBoolean(index));
            case DECIMAL -> {
                var decimal = (DecimalType) field.type();
                yield row.getDecimal(index, decimal.getPrecision(), decimal.getScale())
                        .toBigDecimal().toPlainString();
            }
            case DATE -> String.valueOf(row.getInt(index));
            // SDK TIME is milliseconds since midnight; the ordinary connector
            // TIME column maps to the canonical planner TIME(6) microseconds.
            case TIME_WITHOUT_TIME_ZONE -> Long.toString(row.getInt(index) * 1_000L);
            case TIMESTAMP_WITHOUT_TIME_ZONE -> timestampMicros(row, index,
                    ((TimestampType) field.type()).getPrecision());
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> timestampMicros(row, index,
                    ((LocalZonedTimestampType) field.type()).getPrecision());
            default -> row.getString(index).toString();
        };
    }

    /** The shared Native partition injector consumes signed epoch microseconds. */
    private static String timestampMicros(BinaryRow row, int index, int precision) {
        if (precision > 6) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Paimon Native partition values do not represent nanosecond timestamps");
        }
        var timestamp = row.getTimestamp(index, precision);
        return Long.toString(Math.addExact(Math.multiplyExact(timestamp.getMillisecond(), 1_000L),
                timestamp.getNanoOfMillisecond() / 1_000L));
    }

    private static DataField findField(RowType rowType, String fieldName) {
        for (DataField field : rowType.getFields()) {
            if (field.name().equals(fieldName)) {
                return field;
            }
        }
        return null;
    }

    // ── Schema evolution extraction (R13.1–R13.4) ──

    /** Maps each physical schema once against the selected target of a single scan. */
    public static final class SchemaEvolution {
        private final SchemaManager schemas;
        private final RowType targetType;
        private final Map<String, String> targetOptions;
        private final Map<SourceFileSchema, SchemaEvolutionResult> bySource = new HashMap<>();

        private record SourceFileSchema(long schemaId, boolean lanceTimeMillis) { }

        /** Binds the selected SDK schema declaration for this scan. */
        public SchemaEvolution(FileStoreTable target) {
            this.schemas = target.schemaManager();
            this.targetType = target.rowType();
            this.targetOptions = target.options();
        }

        // The exact selected physical file format, not the table's latest
        // write option, decides its transport representation. Historical
        // Lance files are written by the SDK ArrowFormatWriter as TIME32(ms).
        public SchemaEvolutionResult forSource(long schemaId, String fileFormat) {
            return bySource.computeIfAbsent(new SourceFileSchema(schemaId,
                    "lance".equalsIgnoreCase(fileFormat)), this::load);
        }

        private SchemaEvolutionResult load(SourceFileSchema sourceFile) {
            long schemaId = sourceFile.schemaId();
            if (!schemas.schemaExists(schemaId)) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_READ_ERROR,
                        "Paimon physical file has no exact schema-id=" + schemaId);
            }
            var source = schemas.schema(schemaId);
            Map<Integer, DataField> sourceFields = new HashMap<>();
            source.fields().forEach(field -> sourceFields.put(field.id(), field));
            List<ColumnMapping> mappings = new ArrayList<>();
            List<TypePromotion> promotions = new ArrayList<>();
            for (var field : targetType.getFields()) {
                var physical = sourceFields.get(field.id());
                requireRepresentedMissingColumn(physical, field, targetOptions);
                mappings.add(new ColumnMapping(physical == null ? -1 : physical.id(), field.id(),
                        physical == null ? field.name() : physical.name(), field.name()));
                addTypePromotion(physical, field, promotions, sourceFile.lanceTimeMillis());
            }
            return new SchemaEvolutionResult(mappings, promotions);
        }
    }

    private static void requireRepresentedMissingColumn(DataField physical, DataField target,
            Map<String, String> options) {
        String policy = "fields." + target.name() + ".default-value";
        if (physical == null && options.containsKey(policy)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Paimon Native schema evolution does not represent SDK policy: " + policy);
        }
    }

    private static void addTypePromotion(DataField physical, DataField target, List<TypePromotion> promotions,
            boolean lanceTimeMillis) {
        if (physical == null) {
            return;
        }
        if (physical.type().copy(true).equals(target.type().copy(true))) {
            // SQL's existing TIME declaration uses the canonical microsecond
            // representation. The official physical Lance writer retains
            // TIME32(ms) even for a partition field. Keep its physical type
            // for ordinary reads (including NULL partitions and MOR files);
            // the existing non-null partition constant remains canonical.
            if (lanceTimeMillis && physical.type() instanceof TimeType) {
                promotions.add(new TypePromotion(target.id(), "TIME(3)", "TIME(6)", target.name()));
            }
            return;
        }
        // Paimon precision is declared by the schema, while the existing Native
        // timestamp representation is already microsecond-capable. Widening
        // within that same non-zoned type introduces no runtime cast.
        if (physical.type() instanceof TimestampType sourceTimestamp
                && target.type() instanceof TimestampType targetTimestamp
                && sourceTimestamp.getPrecision() <= targetTimestamp.getPrecision()
                && targetTimestamp.getPrecision() <= 6) {
            return;
        }
        String sourceType = promotionType(physical.type());
        String targetType = promotionType(target.type());
        if (!sourceType.equals(targetType)) {
            promotions.add(new TypePromotion(target.id(), sourceType, targetType, target.name()));
        }
    }

    private static String promotionType(org.apache.paimon.types.DataType type) {
        return switch (type.getTypeRoot()) {
            case TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE -> type.getTypeRoot().name();
            case CHAR, VARCHAR -> "varchar";
            case BINARY, VARBINARY -> "varbinary";
            case DECIMAL -> {
                var decimal = (org.apache.paimon.types.DecimalType) type;
                yield "decimal(" + decimal.getPrecision() + "," + decimal.getScale() + ")";
            }
            default -> throw new ConnectorException(PangrovaErrorCode.CONNECTOR_READ_ERROR,
                    "Unsupported Paimon physical type evolution: " + type);
        };
    }

    /**
     * Immutable result of schema evolution extraction for a single split.
     */
    public record SchemaEvolutionResult(
            List<ColumnMapping> columnMappings,
            List<TypePromotion> typePromotions) {

        public SchemaEvolutionResult {
            columnMappings = List.copyOf(columnMappings);
            typePromotions = List.copyOf(typePromotions);
        }
    }
}
