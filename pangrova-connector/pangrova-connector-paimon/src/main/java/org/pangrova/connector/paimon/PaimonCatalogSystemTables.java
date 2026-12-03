package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonSystemTableView;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.Snapshot;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.fs.Path;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.system.FilesTable;
import org.apache.paimon.table.system.ManifestsTable;
import org.apache.paimon.table.system.OptionsTable;
import org.apache.paimon.table.system.PartitionsTable;
import org.apache.paimon.table.system.SchemasTable;
import org.apache.paimon.table.system.SnapshotsTable;
import org.apache.paimon.types.RowType;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;

import java.io.IOException;
import java.util.Iterator;
import java.util.HashMap;
import java.util.Collection;
import java.util.stream.Collectors;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Private metadata reader for a single catalog-owned accepted generation.
 * It does not look up a table, branch, latest filesystem snapshot, or unqualified history.
 */
@Internal
public final class PaimonCatalogSystemTables {
    private PaimonCatalogSystemTables() {}


    /** Return the official Paimon 2.1.1 system-table schema for these exact views. */
    public static RowType rowType(PaimonSystemTableView view) {
        return switch (view) {
            case SNAPSHOTS -> SnapshotsTable.TABLE_TYPE;
            case SCHEMAS -> SchemasTable.TABLE_TYPE;
            case OPTIONS -> OptionsTable.TABLE_TYPE;
            case MANIFESTS -> ManifestsTable.TABLE_TYPE;
            case FILES -> FilesTable.TABLE_TYPE;
            case PARTITIONS -> PartitionsTable.TABLE_TYPE;
        };
    }

    /** Stream an already authorized accepted metadata view. The host must retain its read owner through completion. */
    public static void read(PaimonSystemTableView view, PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Consumer<InternalRow> consumer) throws Exception {
        Objects.requireNonNull(view);
        Objects.requireNonNull(consumer);
        var budget = PaimonAppendManifestClosure.Budget.maximum();
        try (var selected = PaimonCatalogAppendSession.openAccepted(accepted, members, location, stores)) {
            var snapshot = selected.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(selected.head(), accepted.accepted().root().schemaFingerprint(),
                    snapshot, selected.io(), budget);
            switch (view) {
                case SNAPSHOTS -> consumer.accept(snapshotRow(snapshot));
                case SCHEMAS -> consumer.accept(schemaRow(bound.schema()));
                case OPTIONS -> options(bound.schema(), consumer, budget.records());
                default -> streamMetadata(view, accepted, selected, snapshot, bound, consumer, budget.records());
            }
        }
    }

    private static void streamMetadata(PaimonSystemTableView view, PaimonAcceptedRequest accepted,
            PaimonCatalogAppendSession.AcceptedInput selected, Snapshot snapshot,
            PaimonRetainedSchema.Bound bound, Consumer<InternalRow> consumer, int maxRows) throws Exception {
        var verified = PaimonCatalogAppendSession.requireAcceptedClosure(accepted, selected, snapshot, bound);
        var coverage = new Coverage(view, selected.head(), snapshot, verified, bound.table());
        var table = FileStoreTableFactory.create(selected.io(), new Path(selected.head().tableRoot()),
                bound.schema(), PaimonCatalogAppendSession.environment(selected.loader(), null));
        var builder = sdkTable(view, table).newReadBuilder();
        int count = 0;
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                if (++count > maxRows) throw new IOException("Paimon accepted system row budget exceeded");
                var row = rows.next();
                coverage.accept(row);
                consumer.accept(row);
            }
        }
        coverage.complete();
    }

    private static Table sdkTable(PaimonSystemTableView view, FileStoreTable table) {
        return switch (view) {
            case MANIFESTS -> new ManifestsTable(table);
            case FILES -> new FilesTable(table);
            case PARTITIONS -> new PartitionsTable(table);
            default -> throw new IllegalStateException("Snapshot and schema metadata use the authoritative object");
        };
    }

    // SDK equality filters for snapshots and schemas are range filters and can enumerate earliest/latest.
    // Map the exact official 2.1.1 row schemas from immutable typed objects instead. Parity is tested.
    static InternalRow snapshotRow(Snapshot snapshot) {
        return GenericRow.of(snapshot.id(), snapshot.schemaId(), text(snapshot.commitUser()),
                snapshot.commitIdentifier(), text(snapshot.commitKind().toString()), timestamp(snapshot.timeMillis()),
                text(snapshot.baseManifestList()), text(snapshot.deltaManifestList()),
                text(snapshot.changelogManifestList()),
                snapshot.totalRecordCount(), snapshot.deltaRecordCount(), snapshot.changelogRecordCount(),
                snapshot.watermark(), snapshot.nextRowId(),
                snapshot.operation() == null ? null : text(snapshot.operation().toString()),
                text(snapshot.writerVersion()));
    }

    static InternalRow schemaRow(TableSchema schema) {
        return GenericRow.of(schema.id(), json(schema.fields()), json(schema.partitionKeys()),
                json(schema.primaryKeys()), json(schema.options()), text(schema.comment()),
                timestamp(schema.timeMillis()));
    }

    private static BinaryString text(String value) { return BinaryString.fromString(value); }
    private static BinaryString json(Object value) { return text(JsonSerdeUtil.toFlatJson(value)); }
    private static Timestamp timestamp(long millis) {
        var local = java.time.LocalDateTime.ofInstant(java.time.Instant.ofEpochMilli(millis),
                java.time.ZoneId.systemDefault());
        return Timestamp.fromLocalDateTime(local);
    }

    private static void options(TableSchema schema, Consumer<InternalRow> consumer, int maxRows) throws IOException {
        // The official OptionsTable asks SchemaManager.latest(), which is an unsafe physical enumeration.
        if (schema.options().size() > maxRows) throw new IOException("Paimon accepted option row limit exceeded");
        schema.options().entrySet().stream().sorted(java.util.Map.Entry.comparingByKey())
                .forEach(entry -> consumer.accept(GenericRow.of(text(entry.getKey()), text(entry.getValue()))));
    }

    record PartitionTotals(String label, long rows, long bytes, long files) {
        PartitionTotals plus(PartitionTotals other) {
            return new PartitionTotals(label, Math.addExact(rows, other.rows), Math.addExact(bytes, other.bytes),
                    Math.addExact(files, other.files));
        }
    }

    static Map<PartitionTotals, Integer> partitionCoverage(FileStoreTable table,
            Collection<PaimonAppendManifestClosure.DataFile> files) {
        // SDK groups by the typed binary identity first. Its displayed key=value strings can collide.
        var totals = new HashMap<BinaryRow, PartitionTotals>();
        var type = table.schema().logicalPartitionType();
        var defaultName = table.coreOptions().partitionDefaultName();
        var naming = table.store().pathFactory().partitionComputer();
        var display = FileStorePathFactory.getPartitionComputer(type, defaultName, false);
        for (var file : files) {
            var previous = totals.get(file.partition());
            String label;
            if (previous == null) {
                var spec = naming.generatePartValues(file.partition());
                var typed = InternalRowPartitionComputer.convertSpecToInternalRow(spec, type, defaultName);
                label = display.generatePartValues(typed).entrySet().stream()
                        .map(entry -> entry.getKey() + "=" + entry.getValue()).collect(Collectors.joining("/"));
            } else {
                label = previous.label();
            }
            var value = new PartitionTotals(label, file.rows(), file.bytes(), 1);
            totals.put(file.partition(), previous == null ? value : previous.plus(value));
        }
        var remaining = new HashMap<PartitionTotals, Integer>();
        totals.values().forEach(total -> remaining.merge(total, 1, Math::addExact));
        return remaining;
    }

    static void requirePartition(Map<PartitionTotals, Integer> remaining, PartitionTotals total) throws IOException {
        Integer count = remaining.remove(total);
        if (count == null) throw new IOException("Paimon partition row differs from its retained manifest");
        if (count > 1) remaining.put(total, count - 1);
    }

    /** A swallowed SDK metadata error or duplicate row must not yield a successful partial answer. */
    private static final class Coverage {
        private final PaimonSystemTableView view;
        private final String manifestRoot;
        private final Map<String, Long> pending = new HashMap<>();
        private final long expectedRecords;
        private final Map<PartitionTotals, Integer> partitions = new HashMap<>();
        private final Map<String, PaimonAppendManifestClosure.DataFile> primary;
        private long expectedFiles;
        private long expectedBytes;
        private long files;
        private long bytes;
        private long records;

        private Coverage(PaimonSystemTableView view, PaimonSnapshotCommitPolicy.Head head, Snapshot snapshot,
                PaimonSnapshotCommitPolicy.AppendSelection verified, FileStoreTable table) {
            this.view = view;
            manifestRoot = head.tableRoot() + "/manifest/";
            expectedRecords = snapshot.totalRecordCount();
            primary = verified.dataFiles();
            expectedFiles = primary.size();
            for (var file : primary.values()) {
                expectedBytes = Math.addExact(expectedBytes, file.bytes());
                if (view == PaimonSystemTableView.FILES) pending.put(file.uri(), file.bytes());
            }
            if (view == PaimonSystemTableView.MANIFESTS) {
                for (var receipt : verified.receipts()) {
                    String uri = receipt.uri();
                    if (uri.startsWith(manifestRoot) && !uri.equals(manifestRoot + snapshot.baseManifestList())
                            && !uri.equals(manifestRoot + snapshot.deltaManifestList())) {
                        pending.put(uri, receipt.bytes());
                    }
                }
            } else if (view == PaimonSystemTableView.PARTITIONS) {
                partitions.putAll(partitionCoverage(table, primary.values()));
            }
        }

        private void accept(InternalRow row) throws IOException {
            var type = rowType(view);
            switch (view) {
                case FILES -> {
                    String name = row.getString(type.getFieldIndex("file_path")).toString();
                    long size = row.getLong(type.getFieldIndex("file_size_in_bytes"));
                    requireObject(name, size);
                    files++;
                    bytes = Math.addExact(bytes, size);
                    long count = nonnegative(row, type, "record_count");
                    if (count != primary.get(name).rows()) throw new IOException("Paimon file row count differs");
                    records = Math.addExact(records, count);
                }
                case MANIFESTS -> {
                    String name = row.getString(type.getFieldIndex("file_name")).toString();
                    long size = row.getLong(type.getFieldIndex("file_size"));
                    if (name.contains("/") || row.getLong(type.getFieldIndex("num_deleted_files")) != 0) {
                        throw new IOException("Paimon manifest row is not an admitted append manifest");
                    }
                    requireObject(manifestRoot + name, size);
                    files = Math.addExact(files, nonnegative(row, type, "num_added_files"));
                }
                case PARTITIONS -> {
                    var total = new PartitionTotals(row.getString(type.getFieldIndex("partition")).toString(),
                            nonnegative(row, type, "record_count"), nonnegative(row, type, "file_size_in_bytes"),
                            nonnegative(row, type, "file_count"));
                    requirePartition(partitions, total);
                    files = Math.addExact(files, total.files());
                    bytes = Math.addExact(bytes, total.bytes());
                    records = Math.addExact(records, total.rows());
                }
                default -> throw new IllegalStateException("Unexpected manifest-derived system view");
            }
        }

        private static long nonnegative(InternalRow row, RowType type, String name) throws IOException {
            long value = row.getLong(type.getFieldIndex(name));
            if (value < 0) throw new IOException("Negative Paimon system metadata counter");
            return value;
        }

        private void requireObject(String uri, long size) throws IOException {
            // Every receipt was version/size checked during the bounded preflight. Avoid per-row provider RTT.
            Long expected = pending.remove(uri);
            if (expected == null || expected.longValue() != size) {
                throw new IOException("Paimon system row differs from its exact immutable membership");
            }
        }

        private void complete() throws IOException {
            if (!pending.isEmpty() || !partitions.isEmpty() || files != expectedFiles
                    || (view != PaimonSystemTableView.MANIFESTS && (bytes != expectedBytes
                        || records != expectedRecords))) {
                throw new IOException("Paimon system view does not cover the entire accepted snapshot");
            }
        }
    }
}
