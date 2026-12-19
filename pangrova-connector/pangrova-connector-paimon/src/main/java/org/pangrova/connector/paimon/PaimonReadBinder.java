package org.pangrova.connector.paimon;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.pangrova.connector.paimon.scan.PaimonReadSchema;
import org.pangrova.connector.paimon.statistics.PaimonTableStatisticsReader;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.io.FileNotFoundException;
import java.util.LinkedHashMap;
import java.util.Optional;
import java.util.OptionalLong;

/** Selects one actual SDK snapshot and preserves its ordinary or historical schema mode. */
final class PaimonReadBinder {
    private PaimonReadBinder() {}

    static ConnectorReadSelection bind(Catalog catalog, PaimonTableHandle selector) {
        FileStoreTable table = load(catalog, selector);
        String originalIdentity = selector.properties().get(PaimonTableHandle.SOURCE_IDENTITY_PROPERTY);
        if (originalIdentity != null) requireSelectedTable(table, selector);
        Snapshot snapshot = selectedSnapshot(table, selector);
        String identity = identity(table, snapshot);
        if (originalIdentity != null && !originalIdentity.equals(identity)) {
            throw new IllegalStateException("Selected snapshot changed while reopening the read");
        }
        var schema = PaimonReadSchema.resolve(selector, table, snapshot);
        var columns = PaimonTypeMapper.toPangrovaColumns(schema.rowType(), schema.options());
        var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                new SchemaTableName(selector.schemaName(), selector.tableName()),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, schema.options()),
                TableDeclarationEvidence.EXACT);
        var properties = new LinkedHashMap<>(schema.options());
        properties.put(PaimonTableHandle.SOURCE_IDENTITY_PROPERTY, identity);
        if (selector.snapshotId().isEmpty()
                || "true".equals(selector.properties().get(PaimonTableHandle.CURRENT_SCHEMA_PROPERTY))) {
            properties.put(PaimonTableHandle.CURRENT_SCHEMA_PROPERTY, "true");
        }
        var bound = new PaimonTableHandle(selector.schemaName(), selector.tableName(),
                table.location().toString(), table.uuid(), schema.schemaFingerprint(),
                snapshot == null ? Optional.empty() : Optional.of(snapshot.id()),
                org.apache.paimon.utils.JsonSerdeUtil.toFlatJson(schema.rowType()),
                table.primaryKeys(), table.partitionKeys(), properties, selector.pushedLimit(),
                selector.incrementalRange(), selector.retainedTag());
        var statistics = snapshot != null && selector.incrementalRange().isPresent()
                ? TableStatistics.UNKNOWN : PaimonTableStatisticsReader.build(table, snapshot, schema.rowType());
        validateSelected(table, bound);
        var physicalOwner = "main".equals(table.snapshotManager().branch()) && selector.incrementalRange().isEmpty()
                ? Optional.of(new PhysicalSourceOwner(identity(table, null)))
                : Optional.<PhysicalSourceOwner>empty();
        return new ConnectorReadSelection(bound, declaration, statistics,
                snapshot == null ? ReadSnapshotState.EMPTY
                        : ReadSnapshotState.SNAPSHOT,
                snapshot == null ? OptionalLong.empty() : OptionalLong.of(snapshot.id()), identity,
                Optional.of(new org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity(
                        new org.pangrova.connector.api.metadata.table.TableIdentity("PAIMON", table.uuid(),
                                table.location().toString(), schema.schemaFingerprint()),
                        "paimon.branch-fields.v1:" + table.snapshotManager().branch(), columns,
                        org.pangrova.connector.api.enums.FieldIdStability
                                .SELECTED_SOURCE)),
                selector.snapshotId().isEmpty() && selector.incrementalRange().isEmpty()
                        ? Optional.of(version(table, snapshot)) : Optional.empty(), physicalOwner);
    }

    static TableVersionToken version(FileStoreTable table, Snapshot snapshot) {
        return TableVersionToken.of("PAIMON", table.uuid(),
                snapshot == null ? "EMPTY" : Long.toString(snapshot.id()),
                Long.toString(table.schema().id()), Sha256Digests.sha256Hex(table.location().toString()));
    }

    /** Reopens the original ordinary SDK snapshot of our own canonical version token. */
    static Snapshot reopenVersion(FileStoreTable table, String token) {
        String prefix = table.uuid() + ":";
        String suffix = ":" + table.schema().id() + ":" + Sha256Digests.sha256Hex(table.location().toString());
        if (token.length() <= prefix.length() + suffix.length()
                || !token.startsWith(prefix) || !token.endsWith(suffix)) {
            throw new IllegalStateException("Paimon compaction source differs from the admitted table version");
        }
        String selector = token.substring(prefix.length(), token.length() - suffix.length());
        long id;
        try {
            id = Long.parseLong(selector);
        } catch (NumberFormatException failure) {
            throw new IllegalStateException("Paimon compaction original snapshot cannot be reopened", failure);
        }
        var manager = table.snapshotManager();
        manager.invalidateCache();
        if (id < Snapshot.FIRST_SNAPSHOT_ID || !manager.snapshotExists(id)) {
            throw new IllegalStateException("Paimon compaction original snapshot cannot be reopened");
        }
        Snapshot source = manager.snapshot(id);
        if (!version(table, source).token().equals(token)) {
            throw new IllegalStateException("Paimon compaction source differs from the admitted table version");
        }
        return source;
    }

    /** Explicit statistics use the original bounded SDK plan. The physical snapshot total includes old keys. */
    static TableStatistics keyedStatistics(Catalog catalog, PaimonTableHandle handle,
            ConnectorReadSelection binding, ConnectorQueryAuthority authority) {
        try (var operation = authority.enterOperation()) {
            var selected = requireSelectedTable(load(catalog, handle), handle);
            var snapshot = validateSelected(selected, handle, binding.sourceIdentity());
            var scan = PaimonSnapshotScanView.open(selected, handle, snapshot);
            var planning = new PaimonScanBudget(SplitPlanningBudget.standard(), authority::isClosed,
                    authority::enterOperation, PaimonScanBudget.MAX_METADATA_CANDIDATES);
            var splits = planning.plan(scan, null, snapshot);
            planning.check(splits.size());
            long rows = 0;
            long bytes = 0;
            for (var split : splits) {
                if (!(split instanceof DataSplit data) || data.snapshotId() != snapshot.id()) {
                    throw new IllegalStateException("Paimon statistics split differs from the selected snapshot");
                }
                long physical = 0;
                for (var file : data.dataFiles()) {
                    planning.check(splits.size());
                    bytes = Math.addExact(bytes, file.fileSize());
                    physical = Math.addExact(physical, file.rowCount());
                }
                var merged = data.mergedRowCount();
                if (merged.isPresent() && (merged.getAsLong() < 0 || merged.getAsLong() > physical)) {
                    throw new IllegalStateException("Paimon statistics split has inconsistent logical counts");
                }
                rows = rows < 0 || merged.isEmpty() ? -1 : Math.addExact(rows, merged.getAsLong());
            }
            validate(catalog, binding);
            planning.check(splits.size());
            return new TableStatistics(rows, bytes, binding.statistics().columnStats());
        }
    }

    static void validate(Catalog catalog, ConnectorReadSelection binding) {
        if (!(binding.handle() instanceof PaimonTableHandle handle)) {
            throw new IllegalArgumentException("Ordinary Paimon reads require a catalog-selected SDK handle");
        }
        var table = load(catalog, handle);
        var snapshot = binding.state() == ReadSnapshotState.EMPTY
                ? null : selectedSnapshot(table, handle);
        if (!binding.sourceIdentity().equals(identity(table, snapshot))) {
            throw new IllegalStateException("Selected source identity changed");
        }
        if (binding.physicalOwner().filter(owner -> !"main".equals(table.snapshotManager().branch())
                || !owner.identity().equals(identity(table, null))).isPresent()) {
            throw new IllegalStateException("Selected physical source owner changed");
        }
    }

    static void validateSelected(FileStoreTable table, PaimonTableHandle handle) {
        validateSelected(table, handle, null);
    }

    static Snapshot validateSelected(FileStoreTable table, PaimonTableHandle handle, String bindingIdentity) {
        String expected = handle.properties().get(PaimonTableHandle.SOURCE_IDENTITY_PROPERTY);
        if (bindingIdentity == null && expected == null && handle.incrementalRange().isEmpty()) return null;
        Snapshot snapshot = selectedSnapshot(table, handle);
        String observed = identity(table, snapshot);
        if (bindingIdentity != null && !bindingIdentity.equals(observed)) {
            throw new IllegalStateException("Selected source identity changed");
        }
        if (expected != null && !expected.equals(observed)) {
            throw new IllegalStateException("Selected snapshot changed during split planning");
        }
        return snapshot;
    }

    static FileStoreTable requireSelectedTable(org.apache.paimon.table.Table table, PaimonTableHandle handle) {
        if (!(table instanceof FileStoreTable fileStore)
                || !fileStore.location().toString().equals(handle.tableLocation())
                || !fileStore.uuid().equals(handle.tableUuid())) {
            throw new IllegalStateException("Selected native table identity changed");
        }
        if ("true".equals(handle.properties().get(PaimonTableHandle.CURRENT_SCHEMA_PROPERTY))) {
            var options = new LinkedHashMap<>(handle.properties());
            options.remove(PaimonTableHandle.SOURCE_IDENTITY_PROPERTY);
            options.remove(PaimonTableHandle.CURRENT_SCHEMA_PROPERTY);
            var currentProperties = PaimonTableHandleFactory.fromTable(
                    handle.schemaName(), handle.tableName(), table).properties();
            if (!org.apache.paimon.utils.JsonSerdeUtil.toFlatJson(table.rowType())
                    .equals(handle.rowTypeJson())
                    || !currentProperties.equals(options)) {
                throw new IllegalStateException(
                        "Selected current schema or read options changed before split planning");
            }
        }
        return fileStore;
    }

    static Snapshot selectedSnapshot(FileStoreTable table, PaimonTableHandle handle) {
        if (!table.location().toString().equals(handle.tableLocation())
                || !table.uuid().equals(handle.tableUuid())) {
            throw new IllegalStateException("Selected table identity changed");
        }
        if (handle.snapshotId().isEmpty()) return table.snapshotManager().latestSnapshot();
        long version = handle.snapshotId().orElseThrow();
        if (handle.retainedTag().isPresent()) {
            // The existing bounded planner consumes this verified Snapshot; do not
            // substitute another tag lookup for the admitted physical metadata.
            return PaimonReadSchema.readRetainedTag(table, handle.retainedTag().orElseThrow());
        }
        try {
            return PaimonReadSchema.readSnapshot(table, version);
        } catch (FileNotFoundException missing) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_SNAPSHOT_NOT_FOUND,
                    "Selected snapshot is unavailable: " + version, missing);
        }
    }

    static FileStoreTable load(Catalog catalog, PaimonTableHandle handle) {
        try {
            var table = PaimonTableIdentity.loadPhysical(catalog, handle.schemaName(), handle.tableName());
            if (!(table instanceof FileStoreTable fileStore)) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                        "Selected native read requires physical table snapshots");
            }
            return fileStore;
        } catch (Catalog.TableNotExistException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Selected table is unavailable: " + handle.schemaName() + "." + handle.tableName(), e);
        }
    }

    static String identity(FileStoreTable table, Snapshot snapshot) {
        return PaimonTableIdentity.snapshotIdentity(table, snapshot);
    }
}
