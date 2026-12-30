package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.handle.IcebergDeleteFile;
import org.pangrova.connector.iceberg.handle.IcebergSplit;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.connector.iceberg.read.IcebergEqualityKeyFields;
import org.pangrova.connector.api.metadata.table.ColumnMapping;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Converts Iceberg {@link FileScanTask}s into {@link IcebergSplit}s, including
 * partition value extraction, delete-file descriptors, and residual predicates.
 */
final class IcebergTaskToSplit {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergTaskToSplit.class);

    private final IcebergExpressionToSubstrait expressionConverter;

    IcebergTaskToSplit(IcebergExpressionToSubstrait expressionConverter) {
        this.expressionConverter = expressionConverter;
    }

    /** Converts one planned file scan task into an executable split. */
    IcebergSplit convert(FileScanTask task, String qualifiedTableName,
                         String readMode, long snapshotId, long fromSnapshotId, long toSnapshotId,
                         Schema tableSchema, List<ColumnMapping> columnMappings) {
        for (DeleteFile delete : task.deletes()) {
            if (delete.content() == org.apache.iceberg.FileContent.EQUALITY_DELETES
                    && !org.pangrova.connector.iceberg.handle.IcebergTableHandle.CAPABILITIES
                            .supportsEqualityDeleteRead()) {
                throw new org.pangrova.connector.api.exception.ConnectorException(
                        org.pangrova.common.enums.PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                        "Cannot read Iceberg table " + qualifiedTableName + " at snapshot " + snapshotId
                                + ": equality deletes are not supported (delete file " + delete.path()
                                + ", data file " + task.file().path() + ")");
            }
        }
        return build(task, qualifiedTableName, readMode, snapshotId, fromSnapshotId, toSnapshotId,
                tableSchema, columnMappings, extractTypedDeleteFiles(task, tableSchema));
    }

    /** Only a previously verified SDK closure is eligible for the reserved candidate identity. */
    DataSplit convertRetainedEqualityCandidate(FileScanTask task, String qualifiedTableName, long snapshotId,
            Schema tableSchema, List<ColumnMapping> mappings, CatalogExecutionBinding catalog, String root,
            IcebergRetainedEqualityInputs closure) {
        var base = retainedEqualityBase(task, qualifiedTableName, snapshotId, tableSchema, mappings, catalog,
                root, closure);
        return closure.positions().isEmpty()
                ? ExactSourceReadContract.sealIcebergEqualityCandidate(base, closure.dependencyDetails())
                : ExactSourceReadContract.sealIcebergMixedCandidate(base, closure.dependencyDetails());
    }

    DataSplit retainedEqualityBase(FileScanTask task, String qualifiedTableName, long snapshotId,
            Schema tableSchema, List<ColumnMapping> mappings, CatalogExecutionBinding catalog, String root,
            IcebergRetainedEqualityInputs closure) {
        if (!task.file().location().equals(closure.data().uri())
                || !java.util.Objects.equals(task.file().dataSequenceNumber(), closure.dataSequence())
                || task.deletes().size() != closure.deletes().size() + closure.positions().size()) {
            throw new IllegalArgumentException("Iceberg equality closure differs from the SDK task");
        }
        var split = build(task, qualifiedTableName, "TIME_TRAVEL", snapshotId, 0, 0,
                tableSchema, mappings, List.of()).toDataSplit().toBuilder().setCatalog(catalog).build();
        var partitions = split.getPartitionValuesList().stream()
                .sorted((left, right) -> Utf8Order.compareUnsigned(left.getColumnName(), right.getColumnName()))
                .toList();
        var ordinary = split.toBuilder().clearPartitionValues().addAllPartitionValues(partitions).build();
        return ExactSourceReadContract.attachIceberg(ordinary, closure.data().revision(), root);
    }

    private IcebergSplit build(FileScanTask task, String qualifiedTableName, String readMode,
            long snapshotId, long fromSnapshotId, long toSnapshotId, Schema tableSchema,
            List<ColumnMapping> columnMappings, List<IcebergDeleteFile> deleteFiles) {
        byte[] residualPredicate = expressionConverter.convert(task.residual(), tableSchema)
                .orElse(new byte[0]);
        long dataSeqNum = task.file().dataSequenceNumber() != null
                ? task.file().dataSequenceNumber() : 0L;
        return IcebergSplit.builder(
                        task.file().path().toString(),
                        task.start(),
                        task.length(),
                        task.file().format().name())
                .tableName(qualifiedTableName)
                .dataFileSizeBytes(task.file().fileSizeInBytes())
                .scanEstimate(task.sizeBytes(), task.estimatedRowsCount())
                .partitionValues(extractPartitionValues(task, tableSchema))
                .snapshotId(snapshotId)
                .dataSequenceNumber(dataSeqNum)
                .specId(task.spec().specId())
                .content("DATA")
                .readMode(readMode)
                .fromSnapshotId(fromSnapshotId)
                .toSnapshotId(toSnapshotId)
                .deleteFiles(deleteFiles)
                .columnMappings(columnMappings)
                .residualPredicate(residualPredicate)
                .build();
    }

    /**
     * Iceberg v3 unknown has no readable physical value. A missing-source mapping
     * keeps the Native reader from projecting even a malformed physical column
     * with the same name and makes schema evolution synthesize NULL instead.
     */
    static List<ColumnMapping> withNullOnlyColumns(Schema schema, List<ColumnMapping> mappings) {
        boolean hasUnknown = false;
        for (Types.NestedField field : schema.columns()) {
            if (field.type().typeId() == org.apache.iceberg.types.Type.TypeID.UNKNOWN) {
                hasUnknown = true;
                break;
            }
        }
        // Files scanned with the same selected schema share the immutable mappings.
        if (!hasUnknown) {
            return List.copyOf(mappings);
        }
        List<ColumnMapping> result = new ArrayList<>(mappings);
        for (Types.NestedField field : schema.columns()) {
            if (field.type().typeId() == org.apache.iceberg.types.Type.TypeID.UNKNOWN) {
                result.add(new ColumnMapping(-1, field.fieldId(), field.name(), field.name()));
            }
        }
        return List.copyOf(result);
    }

    /**
     * Extracts partition values from a FileScanTask, evaluating hidden partition
     * transforms (year/month/day/hour/bucket/truncate) on the Java side.
     *
     * <p>For identity partitions the selected schema, not the original partition spec,
     * supplies the top-level column name for the source ID.
     * For hidden transforms, the partition field name (e.g., "date_year") is used
     * as the key, and the transform-evaluated value is already available in the
     * StructLike partition data from the Iceberg SDK.</p>
     *
     * <p>Validates: Requirements R4.2, R4.3</p>
     */
    private Map<String, String> extractPartitionValues(FileScanTask task, Schema selected) {
        StructLike partition = task.file().partition();
        PartitionSpec spec = task.spec();
        if (partition.size() == 0) {
            return Map.of();
        }
        List<PartitionField> fields = spec.fields();
        Map<String, String> values = new LinkedHashMap<>();
        int limit = Math.min(partition.size(), fields.size());
        for (int i = 0; i < limit; i++) {
            PartitionField field = fields.get(i);
            Object value = partition.get(i, Object.class);
            String name = field.name();
            if (field.transform().isIdentity()) {
                // A dropped or nested source cannot supply a top-level constant. The string
                // transport has no null marker, so never inject a literal "null" for SQL NULL.
                var source = selected.asStruct().field(field.sourceId());
                if (source == null || value == null) continue;
                name = source.name();
            } else {
                logHiddenTransform(field, spec.schema(), value);
            }
            if (values.putIfAbsent(name, value == null ? "null" : value.toString()) != null) {
                throw new IllegalArgumentException("Ambiguous Iceberg partition column: " + name);
            }
        }
        return values;
    }

    /** Whole retained materialization files carry only exact current identity
     * partitions, never hidden transforms, dropped columns or guessed NULL strings. */
    static Map<String,String> exactIdentityPartitionValues(StructLike partition,PartitionSpec spec,Schema selected){
        var fields=spec.fields();
        if(partition.size()!=fields.size()||fields.stream().anyMatch(field->!field.transform().isIdentity()))
            throw new IllegalArgumentException("Original materialization requires one exact identity partition spec");
        var values=new LinkedHashMap<String,String>();var names=new java.util.HashSet<String>();
        for(int i=0;i<fields.size();i++){
            var field=selected.asStruct().field(fields.get(i).sourceId());
            if(field==null||!names.add(field.name()))throw new IllegalArgumentException("Changed original identity field");
            Object value=partition.get(i,Object.class);
            if(value!=null)values.put(field.name(),value.toString());
        }
        return Map.copyOf(values);
    }

    private void logHiddenTransform(PartitionField field, Schema schema, Object value) {
        Types.NestedField sourceField = schema.findField(field.sourceId());
        if (sourceField != null) {
            LOG.debug("event=hidden_partition_evaluated field={} source_column={} transform={} value={}",
                    field.name(), sourceField.name(), field.transform(),
                    value == null ? "null" : value.toString());
        }
    }

    /**
     * Extracts typed delete file descriptors from a FileScanTask.
     *
     * <p>Maps Iceberg SDK DeleteFile objects to IcebergDeleteFile records,
     * preserving delete type, equality fields, and sequence numbers.</p>
     */
    private static List<IcebergDeleteFile> extractTypedDeleteFiles(FileScanTask task, Schema selectedSchema) {
        if (task.deletes().isEmpty()) {
            return List.of();
        }
        List<IcebergDeleteFile> result = new ArrayList<>();
        for (DeleteFile deleteFile : task.deletes()) {
            String deleteType = resolveDeleteType(deleteFile);
            List<IcebergEqualityKeyFields.EqualityFieldMapping> keys =
                    deleteFile.content() == FileContent.EQUALITY_DELETES
                    ? IcebergEqualityKeyFields.bind(deleteFile.equalityFieldIds(), task.spec().schema(), selectedSchema)
                    : List.of();
            String dvFilePath = "DELETION_VECTOR".equals(deleteType)
                    ? deleteFile.path().toString() : "";
            result.add(new IcebergDeleteFile(
                    deleteFile.path().toString(),
                    deleteType,
                    IcebergEqualityKeyFields.stableNames(keys),
                    deleteFile.recordCount(),
                    deleteFile.dataSequenceNumber(),
                    dvFilePath,
                    keys.stream().map(IcebergEqualityKeyFields.EqualityFieldMapping::id).toList()));
        }
        return result;
    }

    private static String resolveDeleteType(DeleteFile deleteFile) {
        if (deleteFile.format() != null
                && "puffin".equalsIgnoreCase(deleteFile.format().name())) {
            return "DELETION_VECTOR";
        }
        return switch (deleteFile.content()) {
            case POSITION_DELETES -> "POSITION";
            case EQUALITY_DELETES -> "EQUALITY";
            default -> "POSITION";
        };
    }

    /**
     * Computes column name mappings for schema evolution.
     *
     * <p>Compares all historical schemas with the current schema by field ID.
     * When a column has been renamed (same field ID, different name), a
     * {@link ColumnMapping} is produced so the native reader can find the
     * physical column in older Parquet files by its historical name.</p>
     */
    static List<ColumnMapping> computeColumnMappings(Table table, Schema currentSchema) {
        Map<Integer, String> currentFieldNames = new HashMap<>();
        for (Types.NestedField field : currentSchema.columns()) {
            currentFieldNames.put(field.fieldId(), field.name());
        }

        Set<String> seenMappingKeys = new HashSet<>();
        List<ColumnMapping> mappings = new ArrayList<>();

        for (Schema oldSchema : table.schemas().values()) {
            if (oldSchema.schemaId() == currentSchema.schemaId()) {
                continue;
            }
            for (Types.NestedField oldField : oldSchema.columns()) {
                String currentName = currentFieldNames.get(oldField.fieldId());
                if (currentName != null && !currentName.equals(oldField.name())) {
                    String key = oldField.fieldId() + ":" + oldField.name();
                    if (seenMappingKeys.add(key)) {
                        mappings.add(new ColumnMapping(
                                oldField.fieldId(), oldField.fieldId(),
                                oldField.name(), currentName));
                    }
                }
            }
        }
        return withNullOnlyColumns(currentSchema, mappings);
    }
}
