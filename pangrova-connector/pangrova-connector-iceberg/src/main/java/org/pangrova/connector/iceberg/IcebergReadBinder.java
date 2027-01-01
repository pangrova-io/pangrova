package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.iceberg.handle.IcebergSystemTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergFileTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergPartitionTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergManifestTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;

/** Binds immutable data snapshot evidence without changing ordinary current-schema semantics. */
final class IcebergReadBinder {
    private IcebergReadBinder() {}

    static ConnectorReadSelection bind(IcebergCatalogTables tables, ConnectorTableHandle selector) {
        if (selector instanceof IcebergPartitionTableHandle partitions) {
            for (var input : partitions.derivedQuery().inputs()) validate(tables, input.binding());
            return manifestMetadata(partitions, partitions.baseTable(), partitions.tableName(),
                    partitions.typedColumns(), partitions.sourceIdentity());
        }
        if (selector instanceof IcebergFileTableHandle files) {
            IcebergFileReadSelector.validate(files, tables.resolveTable(files.baseTable()));
            return manifestMetadata(files, files.baseTable(), files.tableName(),
                    files.typedColumns(), fileSourceIdentity(files));
        }
        if (selector instanceof IcebergManifestTableHandle manifests) {
            IcebergManifestReadSelector.validate(manifests, tables.resolveTable(manifests.baseTable()));
            return manifestMetadata(manifests, manifests.baseTable(), manifests.tableName(),
                    manifests.typedColumns(), manifestSourceIdentity(manifests));
        }
        if (selector instanceof IcebergSystemTableHandle system) {
            IcebergMetadataBase.captured(system).orElseThrow().requireCurrent(tables);
            return bindSystem(system);
        }
        var handle = (IcebergTableHandle) selector;
        return bindData(tables.resolveTable(handle), handle, null);
    }

    static ConnectorReadSelection bindSystem(IcebergSystemTableHandle system) {
        var columns = system.typedColumns();
        var metadata = new ConnectorTableMetadata(
                new SchemaTableName(system.baseTable().schemaName(), system.tableName()),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of());
        return new ConnectorReadSelection(system, new ConnectorTableReadMetadata(metadata,
                TableDeclarationEvidence.EXACT), TableStatistics.UNKNOWN,
                ReadSnapshotState.METADATA, OptionalLong.empty(),
                system.sourceIdentity(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    static ConnectorReadSelection bindData(Table table, IcebergTableHandle handle,
            Consumer<Optional<TableIdentity>> beforeSnapshotBinding) {
        return bindData(table, handle, beforeSnapshotBinding, null, null, false);
    }

    /** Reuses the encodings produced from the same query-owned JDBC table during discovery. */
    static ConnectorReadSelection bindDiscoveredData(Table table, IcebergTableHandle discovered,
            IcebergTableHandle selected, Consumer<Optional<TableIdentity>> beforeSnapshotBinding) {
        return bindData(table, selected, beforeSnapshotBinding, discovered, null, false);
    }

    static ConnectorReadSelection bindRetainedData(Table table, IcebergTableHandle handle, String membership) {
        return bindData(table, handle, null, null, membership, false);
    }

    static ConnectorReadSelection bindExternalReadOnly(Table table, IcebergTableHandle handle,
            ExternalIcebergReadSnapshot original, Consumer<Optional<TableIdentity>> check) {
        java.util.Objects.requireNonNull(check, "External Iceberg read needs its original ACL callback");
        requireExternalSnapshot(metadata(table), handle, original);
        return bindData(table, handle.withSnapshotId(original.snapshot()), check, null,
                original.registrationSha256(), true);
    }

    static void validateExternalReadOnly(Table table, IcebergTableHandle handle, ConnectorReadSelection selected,
            ExternalIcebergReadSnapshot original) {
        var captured = metadata(table);
        var snapshot = requireExternalSnapshot(captured, handle, original);
        String expected = externalIdentity(original.registrationSha256(), identity(captured, snapshot));
        if (!expected.equals(selected.sourceIdentity())
                || !expected.equals(handle.properties().get(IcebergTableHandle.SOURCE_IDENTITY_PROPERTY))
                || !original.registrationSha256().equals(
                        handle.properties().get(IcebergAcceptedReads.MEMBERSHIP_PROPERTY))
                || selected.snapshotId().orElse(0) != original.snapshot()
                || selected.physicalOwner().isPresent() || selected.statisticsVersion().isPresent()) {
            throw new IllegalStateException("External Iceberg binding differs from its original registration");
        }
    }

    private static Snapshot requireExternalSnapshot(TableMetadata captured, IcebergTableHandle handle,
            ExternalIcebergReadSnapshot original) {
        var snapshot = captured.snapshot(original.snapshot());
        var name = original.key().table();
        if (!name.schema().equals(handle.schemaName()) || !name.table().equals(handle.tableName())
                || !original.tableUuid().toString().equals(captured.uuid())
                || !original.tableRoot().equals(captured.location())
                || !original.metadataUri().equals(captured.metadataFileLocation())
                || snapshot == null || snapshot.sequenceNumber() != original.sequence()
                || handle.incrementalRange().isPresent()
                || (handle.snapshotId().isPresent() && handle.snapshotId().get() != original.snapshot())) {
            throw new IllegalArgumentException("External Iceberg read differs from its frozen registration");
        }
        return snapshot;
    }

    private static String externalIdentity(String registration, String physicalIdentity) {
        return "iceberg-external-v161:" + registration + ":" + physicalIdentity;
    }

    /**
     * A first append must not turn the original empty selection into a current read.
     * Only open a predecessor named by the authenticated live head. Never follow a
     * location supplied solely by the handle, or rebind it to a recreated table.
     */
    static Table retainedEmpty(Table table, IcebergTableHandle handle) {
        if (!(table instanceof HasTableOperations sdk)
                || !(sdk.operations() instanceof MetaIcebergTableOperations)
                || handle.snapshotId().isPresent() || !IcebergTableHandle.READ_MODE_FULL.equals(handle.readMode())) {
            return table;
        }
        var head = sdk.operations().current();
        if (head.metadataFileLocation().equals(handle.metadataFileLocation())) return table;
        var captured = TableMetadataParser.fromJson(handle.formatMetadataJson());
        if (!head.uuid().equals(captured.uuid()) || !head.location().equals(captured.location())
                || !head.location().equals(handle.tableLocation())) {
            throw new IllegalStateException("Managed Iceberg table identity changed");
        }
        if (captured.currentSnapshot() != null) return table;
        var path = head.previousFiles().stream().map(TableMetadata.MetadataLogEntry::file)
                .filter(handle.metadataFileLocation()::equals).findFirst()
                .orElseThrow(() -> new IllegalStateException("Original empty Iceberg metadata is no longer retained"));
        var directory = java.net.URI.create(head.location() + "/metadata/");
        var file = java.net.URI.create(path);
        if (!directory.equals(file.resolve(".")) || !file.equals(file.normalize()) || file.getQuery() != null
                || file.getFragment() != null) {
            throw new IllegalStateException("Retained Iceberg metadata is outside the table");
        }
        var selected = TableMetadataParser.read(table.io(), path);
        if (!head.uuid().equals(selected.uuid()) || !head.location().equals(selected.location())
                || selected.currentSnapshot() != null || !TableMetadataParser.toJson(selected)
                        .equals(handle.formatMetadataJson())) {
            throw new IllegalStateException("Original empty Iceberg metadata changed");
        }
        return new BaseTable(new StaticTableOperations(selected, table.io()), table.name());
    }

    private static ConnectorReadSelection bindData(Table table, IcebergTableHandle handle,
            Consumer<Optional<TableIdentity>> beforeSnapshotBinding, IcebergTableHandle discovered,
            String membership, boolean externalReadOnly) {
        var liveTable = table;
        table = retainedEmpty(table, handle);
        var capturedMetadata = metadata(table);
        String currentSchemaJson = discovered == null ? null : discovered.schemaJson();
        if (beforeSnapshotBinding != null) {
            if (currentSchemaJson == null) currentSchemaJson = SchemaParser.toJson(capturedMetadata.schema());
            beforeSnapshotBinding.accept(Optional.of(IcebergReadSchema.identity(capturedMetadata, currentSchemaJson)));
        }
        Snapshot snapshot = selectedSnapshot(capturedMetadata, handle);
        if (!externalReadOnly) IcebergManifestCompatibility.requireSelected(table, snapshot);
        String physicalIdentity = identity(capturedMetadata, snapshot);
        String identity = externalReadOnly ? externalIdentity(membership, physicalIdentity) : physicalIdentity;
        var properties = new LinkedHashMap<>(table.properties());
        properties.put(IcebergTableHandle.SOURCE_IDENTITY_PROPERTY, identity);
        properties.remove(IcebergAcceptedReads.MEMBERSHIP_PROPERTY);
        properties.remove(IcebergTableHandle.RETAINED_READ_ONLY_PROPERTY);
        if (membership != null) {
            properties.put(IcebergAcceptedReads.MEMBERSHIP_PROPERTY, membership);
            properties.put(IcebergTableHandle.RETAINED_READ_ONLY_PROPERTY, "true");
        }
        var readSchema = externalReadOnly
                ? IcebergReadSchema.fromExternalRegistration(handle, table, capturedMetadata, snapshot)
                : membership == null
                        ? IcebergReadSchema.resolve(handle, table, capturedMetadata, currentSchemaJson)
                        : IcebergReadSchema.fromAcceptedPublication(handle, table, capturedMetadata, snapshot);
        var declaration = IcebergCatalogTables.readDeclaration(handle, readSchema);
        var schema = readSchema.schema();
        var schemaIdentity = declaration.declarationEvidence() == TableDeclarationEvidence.EXACT
                ? Optional.of(new org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity(
                        readSchema.tableIdentity(), "iceberg.table-fields.v1", declaration.metadata().typedColumns(),
                        org.pangrova.connector.api.enums.FieldIdStability
                                .NON_REUSABLE_NAMESPACE))
                : Optional.<org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity>empty();
        String partitionSpecJson = discovered == null
                ? PartitionSpecParser.toJson(capturedMetadata.spec()) : discovered.partitionSpecJson();
        var bound = new IcebergTableHandle(handle.schemaName(), handle.tableName(), capturedMetadata.location(),
                Optional.ofNullable(snapshot).map(Snapshot::snapshotId),
                readSchema.schemaJson(), partitionSpecJson,
                capturedMetadata.formatVersion(), properties, handle.readMode(), handle.fromSnapshotId(),
                handle.toSnapshotId(), handle.pushedLimit(), capturedMetadata.metadataFileLocation(),
                TableMetadataParser.toJson(capturedMetadata));
        TableStatistics statistics = externalReadOnly ? TableStatistics.UNKNOWN
                : snapshot == null ? new TableStatistics(0, 0, 0, Map.of())
                : IcebergStatisticsCollector.planningStatistics(snapshot, table, bound, schema);
        var physicalOwner = externalReadOnly ? Optional.<PhysicalSourceOwner>empty()
                : physicalOwner(capturedMetadata, bound, schemaIdentity.isPresent());
        return new ConnectorReadSelection(bound, declaration, statistics,
                snapshot == null ? ReadSnapshotState.EMPTY
                        : ReadSnapshotState.SNAPSHOT,
                snapshot == null ? OptionalLong.empty() : OptionalLong.of(snapshot.snapshotId()), identity,
                schemaIdentity, table == liveTable && !externalReadOnly
                        && IcebergTableHandle.READ_MODE_FULL.equals(handle.readMode())
                        && (handle.snapshotId().isEmpty() || membership != null
                                && capturedMetadata.metadataFileLocation().equals(handle.metadataFileLocation()))
                        && capturedMetadata.currentSnapshot() == snapshot
                        && capturedMetadata.schema().schemaId() == schema.schemaId()
                        ? Optional.of(currentVersion(capturedMetadata)) : Optional.empty(), physicalOwner);
    }

    private static Optional<PhysicalSourceOwner> physicalOwner(
            TableMetadata metadata, IcebergTableHandle bound, boolean exactSchema) {
        return exactSchema && bound.incrementalRange().isEmpty()
                ? Optional.of(new PhysicalSourceOwner(identity(metadata, null))) : Optional.empty();
    }

    static TableIdentity liveIdentity(TableMetadata metadata) {
        return IcebergReadSchema.identity(metadata, SchemaParser.toJson(metadata.schema()));
    }

    static TableVersionToken currentVersion(TableMetadata metadata) {
        return IcebergTableIdentity.currentVersion(metadata);
    }

    static void validate(IcebergCatalogTables tables, ConnectorReadSelection binding) {
        if (binding.handle() instanceof IcebergPartitionTableHandle partitions) {
            if (!partitions.sourceIdentity().equals(binding.sourceIdentity())) {
                throw new IllegalStateException("Selected Iceberg partitions binding identity differs");
            }
            for (var input : partitions.derivedQuery().inputs()) validate(tables, input.binding());
            return;
        }
        if (binding.handle() instanceof IcebergFileTableHandle files) {
            if (!fileSourceIdentity(files).equals(binding.sourceIdentity())) {
                throw new IllegalStateException("Selected Iceberg files binding identity differs");
            }
            IcebergFileReadSelector.validate(files, tables.resolveTable(files.baseTable()));
            return;
        }
        if (binding.handle() instanceof IcebergManifestTableHandle manifests) {
            String identity = manifestSourceIdentity(manifests);
            if (!identity.equals(binding.sourceIdentity())) {
                throw new IllegalStateException("Selected Iceberg manifest-list binding identity differs");
            }
            IcebergManifestReadSelector.validate(manifests, tables.resolveTable(manifests.baseTable()));
            return;
        }
        if (binding.handle() instanceof IcebergSystemTableHandle system) {
            IcebergMetadataBase.captured(system).orElseThrow().requireCurrent(tables);
            if (!system.metadataLocation().equals(binding.sourceIdentity())) {
                throw new IllegalStateException("Selected metadata object identity differs");
            }
            return;
        }
        var handle = (IcebergTableHandle) binding.handle();
        validate(tables.resolveTable(handle), handle, binding);
    }

    static void validate(Table table, IcebergTableHandle handle, ConnectorReadSelection binding) {
        // An empty view remains empty after a first write; only its table identity is validated.
        TableMetadata selectedMetadata = metadata(table);
        Snapshot snapshot = binding.state() == ReadSnapshotState.EMPTY
                ? null : selectedSnapshot(selectedMetadata, handle);
        if (binding.snapshotId().isPresent()
                && (snapshot == null || snapshot.snapshotId() != binding.snapshotId().orElseThrow())) {
            throw new IllegalStateException("Selected table or snapshot identity changed");
        }
        String observed = identity(selectedMetadata, snapshot);
        String selected = handle.properties().get(IcebergTableHandle.SOURCE_IDENTITY_PROPERTY);
        if (!binding.sourceIdentity().equals(observed) || (selected != null && !selected.equals(observed))) {
            throw new IllegalStateException("Selected table or snapshot identity changed");
        }
        if (binding.physicalOwner().filter(owner -> !owner.identity().equals(identity(selectedMetadata, null)))
                .isPresent()) {
            throw new IllegalStateException("Selected physical source owner changed");
        }
    }

    static void validateSelected(Table table, IcebergTableHandle handle) {
        String expected = handle.properties().get(IcebergTableHandle.SOURCE_IDENTITY_PROPERTY);
        if (expected == null) return;
        TableMetadata selectedMetadata = metadata(table);
        if (!expected.equals(identity(selectedMetadata, selectedSnapshot(selectedMetadata, handle)))) {
            throw new IllegalStateException("Selected table or snapshot identity changed before split planning");
        }
    }

    static Snapshot selectedSnapshot(Table table, IcebergTableHandle handle) {
        if (!table.location().equals(handle.tableLocation())) {
            throw new IllegalStateException("Selected table location changed");
        }
        if (handle.snapshotId().isEmpty()) return table.currentSnapshot();
        Snapshot snapshot = table.snapshot(handle.snapshotId().orElseThrow());
        if (snapshot == null) {
            throw new IllegalStateException("Selected snapshot is unavailable: " + handle.snapshotId().orElseThrow());
        }
        return snapshot;
    }

    private static Snapshot selectedSnapshot(TableMetadata table, IcebergTableHandle handle) {
        if (!table.location().equals(handle.tableLocation())) {
            throw new IllegalStateException("Selected table location changed");
        }
        if (handle.snapshotId().isEmpty()) return table.currentSnapshot();
        Snapshot snapshot = table.snapshot(handle.snapshotId().orElseThrow());
        if (snapshot == null) {
            throw new IllegalStateException("Selected snapshot is unavailable: " + handle.snapshotId().orElseThrow());
        }
        return snapshot;
    }

    static String identity(Table table, Snapshot snapshot) {
        return identity(metadata(table), snapshot);
    }

    static String identity(TableMetadata selected, Snapshot snapshot) {
        return identity(selected.uuid(), selected.location(), snapshot);
    }

    private static String identity(String uuid, String location, Snapshot snapshot) {
        if (uuid == null || uuid.isBlank()) throw new IllegalStateException("Table UUID is unavailable");
        String selected = snapshot == null ? "EMPTY" : snapshot.snapshotId() + "\0"
                + snapshot.schemaId() + "\0" + snapshot.sequenceNumber() + "\0"
                + snapshot.timestampMillis() + "\0" + snapshot.manifestListLocation();
        return Sha256Digests.sha256Hex(uuid + "\0" + location + "\0" + selected);
    }

    private static TableMetadata metadata(Table table) {
        if (!(table instanceof HasTableOperations operations)) {
            throw new IllegalStateException("Selected read requires actual table identity metadata");
        }
        return operations.operations().current();
    }

    private static ConnectorReadSelection manifestMetadata(ConnectorTableHandle handle, IcebergTableHandle base,
            String name, List<ConnectorTableMetadata.Column> columns, String identity) {
        var metadata = new ConnectorTableMetadata(new SchemaTableName(base.schemaName(), name),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of());
        OptionalLong snapshot = base.snapshotId().stream().mapToLong(Long::longValue).findFirst();
        return new ConnectorReadSelection(handle,
                new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT),
                TableStatistics.UNKNOWN, snapshot.isPresent() ? ReadSnapshotState.SNAPSHOT : ReadSnapshotState.METADATA,
                snapshot, identity, Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static String manifestSourceIdentity(IcebergManifestTableHandle manifests) {
        return manifests.empty() ? manifests.tableUuid()
                : manifests.manifestListLocation() + "#" + manifests.manifestListSha256();
    }

    private static String fileSourceIdentity(IcebergFileTableHandle files) {
        StringBuilder identity = new StringBuilder(manifestSourceIdentity(files.manifestSelection()));
        identity.append('\0').append(files.manifestSelection().metadataLocation());
        for (var spec : files.manifestSelection().protocolPartitionSpecs()) {
            identity.append('\0').append(java.util.HexFormat.of().formatHex(spec.toByteArray()));
        }
        for (var metric : files.metricFields()) {
            identity.append('\0').append(java.util.HexFormat.of().formatHex(metric.toByteArray()));
        }
        if (files.entries()) {
            identity.append("\0entries");
        }
        for (var manifest : files.manifests()) {
            identity.append('\0').append(manifest.uri()).append('\0')
                    .append(manifest.length()).append('\0').append(manifest.sha256())
                    .append('\0').append(manifest.specId()).append('\0').append(manifest.content());
        }
        return Sha256Digests.sha256Hex(identity.toString());
    }
}
