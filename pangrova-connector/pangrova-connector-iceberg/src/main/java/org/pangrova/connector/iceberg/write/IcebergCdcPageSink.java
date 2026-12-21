package org.pangrova.connector.iceberg.write;

import org.pangrova.protocol.catalog.enums.IcebergCdcSlotKind;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.connector.iceberg.manifest.IcebergManifestExecution;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.util.StructLikeWrapper;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types.NestedField;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.IcebergCdcIssuedWrite;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.api.write.ExactValueCoercion;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.type.IcebergTypeMapper;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;

/** Stages ordered before/after images as a single Iceberg v2 position-delete and append fragment. */
public final class IcebergCdcPageSink implements ConnectorCdcPageSink {
    private static final Set<TypeID> TYPES = Set.of(
            TypeID.BOOLEAN, TypeID.INTEGER, TypeID.LONG, TypeID.STRING, TypeID.DECIMAL,
            TypeID.DATE, TypeID.TIME, TypeID.TIMESTAMP, TypeID.BINARY, TypeID.FIXED,
            TypeID.FLOAT, TypeID.DOUBLE);
    private static final long MAX_SCAN_BYTES = 64L * 1024 * 1024;
    private static final long MAX_SCAN_ROWS = 100_000;
    private static final int MAX_SCAN_FILES = 1_024;
    private static final int MAX_IMAGES = 20_000;

    private final Table table;
    private final IcebergOutputTableHandle handle;
    private final Schema schema;
    private final IssuedOutputs issued;
    private final List<Change> changes = new ArrayList<>();
    private final List<DeleteFile> deleteFiles = new ArrayList<>();
    private boolean awaitingAfter;
    private boolean stopped;
    private boolean staged;

    IcebergCdcPageSink(Table table, IcebergOutputTableHandle handle) {
        this(table, handle, null);
    }

    IcebergCdcPageSink(Table table, IcebergOutputTableHandle handle, IssuedOutputs issued) {
        requireSupported(table, handle);
        if (issued != null && (!table.spec().isUnpartitioned()
                || table.currentSnapshot() == null
                || table.currentSnapshot().snapshotId() != handle.baseSnapshotId())) {
            throw new IllegalArgumentException("Original Iceberg CDC requires its exact unpartitioned v2 parent");
        }
        this.table = table;
        this.handle = handle;
        this.schema = IcebergTableHandleFactory.parseSchema(handle);
        this.issued = issued;
    }

    /** The trusted private SDK owner supplies this exact two-slot task, not an arbitrary output location. */
    @Internal
    public static IcebergCdcPageSink forIssued(Table table, IcebergOutputTableHandle handle,
            IcebergCdcIssuedWrite allocation, Runnable discardUnsubmitted) {
        var original = allocation.original();
        if (!IcebergOutputTableHandle.MODE_MERGE.equals(handle.writeMode())
                || !original.tableUuid().toString().equals(handle.tableUuid())
                || !original.scope().tableRoot().equals(handle.tableLocation())
                || !original.scope().tableRoot().equals(table.location())
                || !original.schema().equals(handle.schemaName()) || !original.table().equals(handle.tableName())
                || original.baseSnapshot() != handle.baseSnapshotId()) {
            throw new IllegalArgumentException("Issued CDC sink differs from its original output");
        }
        return new IcebergCdcPageSink(table, handle, new IssuedOutputs(allocation.uri(),
                allocation.uri(IcebergCdcSlotKind.POSITION_DELETE), discardUnsubmitted));
    }

    record IssuedOutputs(String data, String deletes, Runnable discardUnsubmitted) {
        IssuedOutputs {
            java.util.Objects.requireNonNull(data);
            java.util.Objects.requireNonNull(deletes);
            java.util.Objects.requireNonNull(discardUnsubmitted);
            if (data.equals(deletes)) throw new IllegalArgumentException("Original CDC output roles must differ");
        }
    }

    /** Checks the declaration supported by the mutation sink before source offsets are admitted. */
    public static void requireSupported(Table table, IcebergOutputTableHandle handle) {
        if (handle.formatVersion() != 2 || !supportedPartitioning(table)
                || table.schema().columns().stream().anyMatch(field -> !TYPES.contains(field.type().typeId()))) {
            throw new UnsupportedOperationException(
                    "Iceberg CDC mutations require unpartitioned or stable identity-partitioned v2 tables "
                            + "with boolean, integer, bigint, string, exact decimal, finite floating-point, "
                            + "microsecond temporal or byte columns");
        }
        if (!handle.schemaJson().equals(SchemaParser.toJson(table.schema()))
                || !handle.partitionSpecJson().equals(org.apache.iceberg.PartitionSpecParser.toJson(table.spec()))) {
            throw new IllegalStateException("Iceberg CDC target declaration changed after admission");
        }
    }

    private static boolean supportedPartitioning(Table table) {
        if (table.spec().isUnpartitioned()) {
            // Retain the previous unpartitioned declaration scope.
            return table.specs().values().stream().noneMatch(spec -> spec.isPartitioned());
        }
        // Historical spec evolution and non-identity transforms need a separate
        // qualification. Only one stable, exact source partition tuple is admitted.
        return table.specs().size() == 1
                && table.spec().fields().stream().allMatch(field -> field.transform().isIdentity());
    }

    @Override
    public List<Column> targetKeyColumns() {
        var identifiers = schema.identifierFieldIds();
        if (identifiers.isEmpty()) {
            return List.of();
        }
        // The original output schema has already been compared with the actual SDK table.
        // Identifiers describe values, not a guarantee of row uniqueness in Iceberg.
        var fields = schema.columns().stream().filter(field -> identifiers.contains(field.fieldId())).toList();
        if (fields.size() != identifiers.size()) {
            return List.of();
        }
        try {
            return IcebergTypeMapper.toPangrovaColumns(new Schema(fields), table.properties());
        } catch (IllegalArgumentException unsupportedKeyType) {
            return List.of();
        }
    }

    @Override
    public void appendRow(TypedRow row, CdcRowKind kind) {
        if (stopped || changes.size() >= MAX_IMAGES) {
            throw new IllegalStateException("Iceberg CDC sink is closed or exceeds the row-image limit");
        }
        java.util.Objects.requireNonNull(kind, "CDC row kind");
        if (awaitingAfter != (kind == CdcRowKind.UPDATE_AFTER)) {
            throw new IllegalArgumentException("Iceberg CDC UPDATE requires adjacent before and after images");
        }
        boolean nextAwaitingAfter = kind == CdcRowKind.UPDATE_BEFORE;
        boolean removing = kind == CdcRowKind.DELETE || nextAwaitingAfter;
        changes.add(new Change(rowKey(row), removing ? null : row));
        awaitingAfter = nextAwaitingAfter;
    }

    private List<Object> rowKey(TypedRow row) {
        if (row.columnCount() != schema.columns().size()) {
            throw new IllegalArgumentException("Iceberg CDC requires a complete row image");
        }
        return schema.columns().stream().map(field -> {
            if (!row.containsColumn(field.name())) {
                throw new IllegalArgumentException("Iceberg CDC row image lacks " + field.name());
            }
            Object raw = row.getRaw(field.name());
            Object normalized = normalizeValue(field, raw);
            if (normalized instanceof Float value) {
                requireExactFloating(field, raw, value.doubleValue());
            } else if (normalized instanceof Double value) {
                requireExactFloating(field, raw, value);
            }
            return normalized;
        }).toList();
    }

    private static Object normalizeValue(org.apache.iceberg.types.Types.NestedField field, Object raw) {
        if (raw == null && field.isOptional()) return null;
        return switch (field.type().typeId()) {
            case BOOLEAN -> raw instanceof Boolean value ? value : invalidValue(field.name());
            // Match the destination's exact integer domain before comparing before-images.
            // Source declarations may legitimately carry an integral decimal or binary number.
            case INTEGER -> raw == null ? invalidValue(field.name()) : ExactValueCoercion.toInt(raw, field.name());
            case LONG -> raw == null ? invalidValue(field.name()) : ExactValueCoercion.toLong(raw, field.name());
            case FLOAT -> raw == null ? invalidValue(field.name()) : ExactValueCoercion.toFloat(raw, field.name());
            case DOUBLE -> raw == null ? invalidValue(field.name()) : ExactValueCoercion.toDouble(raw, field.name());
            case STRING -> raw instanceof String value ? value : invalidValue(field.name());
            case DECIMAL -> decimalImage(field, raw);
            case DATE -> dateImage(field, raw);
            case TIME -> timeImage(field, raw);
            case TIMESTAMP -> timestampImage(field, raw);
            case BINARY, FIXED -> binaryImage(field, raw);
            default -> throw new IllegalStateException("Unsupported Iceberg CDC column: " + field.name());
        };
    }

    // Source images must already have a finite, exactly representable destination value.
    // SDK rows may contain ordinary NaN or infinity written outside CDC; retain their own typed
    // identity for scanning without admitting these values as a CDC before or after image.
    private static void requireExactFloating(NestedField field, Object raw, double value) {
        if (!Double.isFinite(value)) {
            invalidValue(field.name());
        }
        if (raw instanceof Float || raw instanceof Double) {
            if (Double.doubleToRawLongBits(((Number) raw).doubleValue()) != Double.doubleToRawLongBits(value)) {
                invalidValue(field.name());
            }
            return;
        }
        BigDecimal exact = exactDecimal(raw);
        if (exact == null || exact.compareTo(new BigDecimal(value)) != 0) {
            invalidValue(field.name());
        }
    }

    private static BigDecimal exactDecimal(Object raw) {
        if (raw instanceof BigDecimal decimal) return decimal;
        if (raw instanceof BigInteger integer) return new BigDecimal(integer);
        if (raw instanceof Byte || raw instanceof Short || raw instanceof Integer || raw instanceof Long) {
            return BigDecimal.valueOf(((Number) raw).longValue());
        }
        return null;
    }

    private static Object decimalImage(NestedField field, Object raw) {
        var type = (org.apache.iceberg.types.Types.DecimalType) field.type();
        Object normalized = IcebergValueCoercion.coerceValue(raw, type, field.name());
        if (!(normalized instanceof java.math.BigDecimal decimal) || decimal.scale() != type.scale()
                || decimal.precision() > type.precision()) {
            return invalidValue(field.name());
        }
        return decimal;
    }

    // SDK expression predicates accept the internal epoch units, while SDK records use
    // the generic Java temporal types. Canonicalize both observations exactly once here.
    private static Object dateImage(NestedField field, Object raw) {
        Object value = IcebergValueCoercion.coerceValue(raw, field.type(), field.name());
        if (value instanceof LocalDate date) {
            return Math.toIntExact(date.toEpochDay());
        }
        return invalidValue(field.name());
    }

    private static Object timeImage(NestedField field, Object raw) {
        Object value = IcebergValueCoercion.coerceValue(raw, field.type(), field.name());
        if (value instanceof LocalTime time) {
            return DateTimeUtil.microsFromTime(time);
        }
        return invalidValue(field.name());
    }

    private static Object timestampImage(NestedField field, Object raw) {
        var type = (org.apache.iceberg.types.Types.TimestampType) field.type();
        // A neutral UTC LocalDateTime may represent a declared zoned source instant. A
        // zoned SDK observation, however, must never be reinterpreted as naive wall time.
        if (!type.shouldAdjustToUTC() && raw instanceof OffsetDateTime) {
            return invalidValue(field.name());
        }
        Object value = IcebergValueCoercion.coerceValue(raw, type, field.name());
        if (type.shouldAdjustToUTC() && value instanceof OffsetDateTime time) {
            return DateTimeUtil.microsFromTimestamptz(time);
        }
        if (!type.shouldAdjustToUTC() && value instanceof LocalDateTime time) {
            return DateTimeUtil.microsFromTimestamp(time);
        }
        return invalidValue(field.name());
    }

    // SDK generic records represent BINARY as ByteBuffer and FIXED as byte[];
    // SDK predicate literals use ByteBuffer for both. Never compare array identity or borrow a reader's buffer.
    private static Object binaryImage(NestedField field, Object raw) {
        ByteBuffer view;
        if (raw instanceof byte[] bytes) {
            view = ByteBuffer.wrap(bytes);
        } else if (raw instanceof ByteBuffer bytes) {
            view = bytes.duplicate();
        } else {
            return invalidValue(field.name());
        }
        if (field.type().typeId() == TypeID.FIXED
                && view.remaining() != ((org.apache.iceberg.types.Types.FixedType) field.type()).length()) {
            return invalidValue(field.name());
        }
        byte[] owned = new byte[view.remaining()];
        view.get(owned);
        return ByteBuffer.wrap(owned).asReadOnlyBuffer();
    }

    private static Object invalidValue(String column) {
        throw new IllegalArgumentException("Iceberg CDC image has an invalid value for " + column);
    }

    @Override
    public void appendPage(Page page) {
        page.rows().forEach(row -> appendRow(row, CdcRowKind.INSERT));
    }

    @Override
    public byte[] finishWithMetadata() {
        if (stopped || awaitingAfter) {
            throw new IllegalStateException("Iceberg CDC sink cannot finish a partial or stopped batch");
        }
        stopped = true;
        var matches = new LinkedHashMap<List<Object>, List<Match>>();
        changes.forEach(change -> matches.computeIfAbsent(change.key(), ignored -> new ArrayList<>()));
        Map<String, DataFile> sourceFiles = new LinkedHashMap<>();
        Set<List<Object>> removalKeys = changes.stream()
                .filter(change -> change.after() == null)
                .map(Change::key).collect(Collectors.toCollection(LinkedHashSet::new));
        if (!removalKeys.isEmpty()) {
            // Only a DELETE or UPDATE_BEFORE identifies an existing row. A positive image
            // is an append, not an old-row lookup; include it if a later operation removes it.
            loadMatches(matches, sourceFiles, removalKeys);
        }
        var deletions = applyChanges(matches);
        stageDeletes(sourceFiles, deletions);
        List<TypedRow> inserts = matches.values().stream().flatMap(List::stream)
                .map(Match::after).filter(java.util.Objects::nonNull).toList();
        String deletes = deleteFiles.stream().map(file -> ContentFileParser.toJson(file, table.spec()))
                .collect(Collectors.joining(",", "[", "]"));
        String append = stageInserts(inserts);
        staged = true;
        return ("{\"operation\":\"CDC_MERGE\",\"dataFiles\":" + append + ",\"deleteFiles\":" + deletes + "}")
                .getBytes(StandardCharsets.UTF_8);
    }

    private void stageDeletes(Map<String, DataFile> sources, Map<String, List<Long>> deletions) {
        if (issued == null) {
            for (var entry : deletions.entrySet()) {
                deleteFiles.add(IcebergDeleteWriter.buildPositionDeleteFile(
                        table, sources.get(entry.getKey()), entry.getValue().stream().sorted().toList()));
            }
        } else if (!deletions.isEmpty()) {
            var removals = deletions.entrySet().stream().map(entry -> new IcebergIssuedPositionDeletes.Removal(
                    sources.get(entry.getKey()), entry.getValue().stream().sorted().toList())).toList();
            deleteFiles.add(IcebergIssuedPositionDeletes.write(table, handle.baseSnapshotId(), issued.deletes(),
                    removals, MAX_IMAGES, issued.discardUnsubmitted()));
        }
    }

    private Map<String, List<Long>> applyChanges(Map<List<Object>, List<Match>> matches) {
        Map<String, List<Long>> deletes = new TreeMap<>();
        for (Change change : changes) {
            List<Match> candidates = matches.get(change.key());
            if (change.after() != null) {
                candidates.add(new Match(null, -1, change.after()));
                continue;
            }
            if (candidates.size() != 1) {
                throw new IllegalStateException("Iceberg CDC before-image must identify exactly one live row");
            }
            Match match = candidates.remove(0);
            if (match.path() != null) {
                deletes.computeIfAbsent(match.path(), ignored -> new ArrayList<>()).add(match.position());
            }
        }
        return deletes;
    }

    private void loadMatches(Map<List<Object>, List<Match>> matches, Map<String, DataFile> sourceFiles,
            Set<List<Object>> removalKeys) {
        if (handle.baseSnapshotId() == IcebergOutputTableHandle.NO_SNAPSHOT) return;
        var budget = new ScanBudget();
        IcebergManifestCompatibility.requireSelected(table, table.snapshot(handle.baseSnapshotId()));
        var scan = table.newScan().useSnapshot(handle.baseSnapshotId())
                .filter(candidateFiles(removalKeys));
        try (var tasks = IcebergManifestExecution.planFiles(scan)) {
            for (var task : tasks) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new IllegalStateException("Iceberg CDC snapshot scan interrupted");
                }
                if (task.spec().specId() != table.spec().specId() || task.start() != 0
                        || task.file().format() != FileFormat.PARQUET) {
                    throw new UnsupportedOperationException("Iceberg CDC requires current-spec whole Parquet files");
                }
                budget.add(task.file());
                for (var delete : task.deletes()) {
                    if (delete.format() != FileFormat.PARQUET || delete.content() != FileContent.POSITION_DELETES) {
                        throw new UnsupportedOperationException("Iceberg CDC requires Parquet position deletes");
                    }
                    budget.add(delete);
                }
                String path = task.file().path().toString();
                if (sourceFiles.putIfAbsent(path, task.file().copy()) != null) {
                    throw new IllegalStateException("Iceberg CDC base scan contains a duplicate source file");
                }
                var verifyPartition = partitionVerifier(task.file());
                IcebergCompactionExecutor.forEachSurvivingRow(table, schema, task,
                        IcebergCompactionExecutor.deletedPositions(table, task), (row, position) -> {
                            verifyPartition.accept(row);
                            List<Object> key = schema.columns().stream().map(field -> {
                                Object value = row.getField(field.name());
                                return normalizeValue(field, value instanceof CharSequence chars
                                        ? chars.toString() : value);
                            }).toList();
                            if (removalKeys.contains(key)) {
                                matches.get(key).add(new Match(path, position, null));
                            }
                        });
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to scan the Iceberg CDC base snapshot", failure);
        }
    }

    /**
     * Let the official SDK use its inclusive file-metrics and identity-partition
     * evaluation for complete, typed row-image tuples. It only selects whole
     * candidate files: physical row positions are still counted by the scanner.
     * An overly wide row domain falls back to its exact partition projection.
     */
    private Expression candidateFiles(Set<List<Object>> keys) {
        // Historical column defaults/evolution remain on the existing partition-only path.
        if (table.schemas().size() == 1 && boundedTupleFilter(schema.columns(), keys.size())) {
            return exactTupleFilter(schema.columns(), keys);
        }
        if (table.spec().isUnpartitioned() || keys.isEmpty()) {
            return Expressions.alwaysTrue();
        }
        var fields = table.spec().fields().stream().map(field -> schema.findField(field.sourceId())).toList();
        if (fields.stream().anyMatch(field -> field.name().contains("."))) {
            // SDK expression references interpret dots as nested field paths.
            return Expressions.alwaysTrue();
        }
        var positions = fields.stream().map(schema.columns()::indexOf).toList();
        var tuples = new LinkedHashSet<List<Object>>();
        for (var key : keys) {
            tuples.add(positions.stream().map(key::get).toList());
            if (!boundedTupleFilter(fields, tuples.size())) {
                return Expressions.alwaysTrue();
            }
        }
        return exactTupleFilter(fields, tuples);
    }

    private static boolean boundedTupleFilter(List<NestedField> fields, int tuples) {
        return tuples > 0 && tuples <= MAX_SCAN_FILES && !fields.isEmpty()
                && (long) fields.size() * tuples <= MAX_IMAGES
                && fields.stream().noneMatch(field -> field.name().contains("."));
    }

    private static Expression exactTupleFilter(List<NestedField> fields,
            Set<List<Object>> tuples) {
        var alternatives = new ArrayList<Expression>(tuples.size());
        for (var tuple : tuples) {
            var components = new ArrayList<Expression>(fields.size());
            for (int column = 0; column < fields.size(); column++) {
                String name = fields.get(column).name();
                Object value = tuple.get(column);
                components.add(value == null ? Expressions.isNull(name) : Expressions.equal(name, value));
            }
            alternatives.add(combine(components, 0, components.size(), Expressions::and));
        }
        return combine(alternatives, 0, alternatives.size(), Expressions::or);
    }

    private static Expression combine(List<Expression> terms, int start, int end, BinaryOperator<Expression> operator) {
        if (end - start == 1) {
            return terms.get(start);
        }
        int middle = start + (end - start) / 2;
        return operator.apply(combine(terms, start, middle, operator), combine(terms, middle, end, operator));
    }

    private Consumer<Record> partitionVerifier(DataFile source) {
        if (table.spec().isUnpartitioned()) return ignored -> {};
        var key = new PartitionKey(table.spec(), schema);
        var lookup = StructLikeWrapper.forType(table.spec().partitionType());
        var expected = lookup.copyFor(source.partition());
        var internalRow = new InternalRecordWrapper(schema.asStruct());
        return row -> {
            key.partition(internalRow.wrap(row));
            if (!expected.equals(lookup.set(key))) {
                throw new IllegalStateException("Iceberg CDC base row is outside its declared identity partition");
            }
        };
    }

    private String stageInserts(List<TypedRow> inserts) {
        if (inserts.isEmpty()) return "[]";
        var context = new IcebergWriteContext(table, schema, handle.schemaName(), handle.tableName());
        try (var sink = issued == null ? new IcebergPageSink(context)
                : new IcebergPageSink(context, issued.data())) {
            try {
                sink.appendPage(new Page(schema.columns().stream().map(field -> field.name()).toList(), inserts));
                return new String(sink.finishWithMetadata(), StandardCharsets.UTF_8);
            } catch (RuntimeException | Error failure) {
                if (issued != null) ResourceCloser.closeOnFailure(failure, issued.discardUnsubmitted()::run);
                try {
                    sink.abort();
                } catch (RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }
    }

    @Override
    public void abort() {
        stopped = true;
        if (!staged) {
            if (issued == null) {
                deleteFiles.forEach(file -> table.io().deleteFile(file.path().toString()));
            } else {
                issued.discardUnsubmitted().run();
            }
            deleteFiles.clear();
        }
    }

    @Override
    public void close() {
        abort();
    }

    private record Change(List<Object> key, TypedRow after) {}

    private record Match(String path, long position, TypedRow after) {}

    private static final class ScanBudget {
        private long bytes;
        private long rows;
        private int files;

        private void add(ContentFile<?> file) {
            bytes = Math.addExact(bytes, file.fileSizeInBytes());
            rows = Math.addExact(rows, file.recordCount());
            if (++files > MAX_SCAN_FILES || rows > MAX_SCAN_ROWS || bytes > MAX_SCAN_BYTES) {
                throw new IllegalArgumentException("Iceberg CDC base exceeds the bounded mutation scan limit");
            }
        }
    }
}
