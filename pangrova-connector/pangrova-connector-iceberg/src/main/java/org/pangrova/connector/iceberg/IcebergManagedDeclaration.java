package org.pangrova.connector.iceberg;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.io.IOException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;

/** The official SDK decodes one bounded primary object. This path owns no FileIO or catalog. */
public final class IcebergManagedDeclaration implements ManagedIcebergDeclaration {
    private static final int MAX_FIELDS = 1024;

    @Override
    public RefreshDraft prepareRefresh(ConnectorReadSelection source, MetadataObject metadata,
            List<String> projection, String targetRoot) {
        if (!(source.handle() instanceof Declaration bound) || !bound.receipt().equals(metadata.receipt())
                || projection.isEmpty() || projection.size() > MAX_FIELDS) {
            throw new IllegalArgumentException("Missing exact refresh source or projection");
        }
        StorageObjectScope.canonical("s3", targetRoot);
        var root = bound.identity().location();
        if (targetRoot.endsWith("/") || root.equals(targetRoot) || root.startsWith(targetRoot + "/")
                || targetRoot.startsWith(root + "/")) {
            throw new IllegalArgumentException("A refresh requires a separate private table root");
        }
        var selected = original(UUID.fromString(bound.identity().formatTableUuid()), root, metadata);
        if (selected.currentSnapshot() == null
                || selected.currentSnapshot().snapshotId() != source.snapshotId().orElseThrow()
                || !sourceIdentity(selected, bound.receipt()).equals(source.sourceIdentity())) {
            throw new IllegalArgumentException("Changed refresh source snapshot");
        }
        var fields = selected.schema().columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                org.apache.iceberg.types.Types.NestedField::name, java.util.function.Function.identity()));
        var names = List.copyOf(projection);
        if (names.stream().distinct().count() != names.size() || !fields.keySet().containsAll(names)) {
            throw new IllegalArgumentException("Expected a unique top-level projection of the original source");
        }
        // Do not copy source history, partitioning, policies or table properties into a new physical identity.
        var schema = new Schema(names.stream().map(fields::get).toList());
        var empty = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                targetRoot, Map.of("format-version", "2"));
        var draft = IcebergPublicationMetadata.initial(empty);
        return new RefreshDraft(UUID.fromString(empty.uuid()), targetRoot, draft.uri(), draft.bytes());
    }

    @Override
    public Publication publication(UUID tableUuid, String tableRoot, MetadataObject metadata,
            Optional<MetadataObject> previous) {
        var current = original(tableUuid, tableRoot, metadata);
        var snapshot = current.currentSnapshot();
        if (previous.isEmpty()) {
            IcebergPublicationMetadata.requireInitial(current);
        } else {
            var previousObject = previous.orElseThrow();
            var parent = original(tableUuid, tableRoot, previousObject);
            var base = parent.currentSnapshot();
            if (base == null) IcebergPublicationMetadata.requireInitial(parent);
            requireSameTable(metadata, previousObject, current, parent);
            if (snapshot == null || !org.apache.iceberg.DataOperations.APPEND.equals(snapshot.operation())
                    || !java.util.Objects.equals(snapshot.parentId(), base == null ? null : base.snapshotId())
                    || snapshot.sequenceNumber() != Math.addExact(parent.lastSequenceNumber(), 1)
                    || current.lastSequenceNumber() != snapshot.sequenceNumber()
                    || snapshot.schemaId() == null || snapshot.schemaId() != current.currentSchemaId()) {
                throw new IllegalArgumentException("Expected a direct managed Iceberg append");
            }
        }
        var fields = current.schema().columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                org.apache.iceberg.types.Types.NestedField::fieldId, org.apache.iceberg.types.Types.NestedField::name));
        return new Publication(snapshot == null ? OptionalLong.empty() : OptionalLong.of(snapshot.snapshotId()),
                current.lastSequenceNumber(), fields, current.properties());
    }

    private static void requireSameTable(MetadataObject metadata, MetadataObject previousObject,
            TableMetadata current, TableMetadata parent) {
        var history = current.previousFiles();
        if (!metadata.receipt().revision().scopeSha256()
                .equals(previousObject.receipt().revision().scopeSha256())
                || metadata.receipt().uri().equals(previousObject.receipt().uri())
                || history.isEmpty()
                || !history.get(history.size() - 1).file().equals(previousObject.receipt().uri())
                || !current.schema().sameSchema(parent.schema())
                || current.currentSchemaId() != parent.currentSchemaId()
                || !current.properties().equals(parent.properties())
                || current.defaultSpecId() != parent.defaultSpecId()
                || current.defaultSortOrderId() != parent.defaultSortOrderId()) {
            throw new IllegalArgumentException("Expected a direct managed Iceberg append");
        }
    }

    private static TableMetadata original(UUID uuid, String root, MetadataObject object) {
        var receipt = object.receipt();
        StorageObjectScope.object("s3", root + "/metadata", receipt.uri());
        var value = IcebergPublicationMetadata.read(new InMemoryInputFile(receipt.uri(), object.bytes()));
        if (uuid.equals(new UUID(0, 0)) || receipt.revision().provider() != StorageType.S3
                || value.formatVersion() != 2 || !uuid.toString().equals(value.uuid())
                || !root.equals(value.location()) || value.schema().columns().size() > MAX_FIELDS) {
            throw new IllegalArgumentException("Original metadata differs from the managed Iceberg table");
        }
        return value;
    }

    @Override
    public ConnectorReadSelection bind(SchemaTableName table, UUID tableUuid, String tableRoot, long snapshotId,
            Map<Integer, String> fields, MetadataObject metadata) {
        if (table.schema().isBlank() || table.table().isBlank() || table.table().contains("$")
                || tableUuid.equals(new UUID(0, 0)) || snapshotId <= 0 || fields.isEmpty()
                || fields.size() > MAX_FIELDS || metadata.receipt().revision().provider() != StorageType.S3) {
            throw new IllegalArgumentException("Invalid managed Iceberg declaration");
        }
        var roster = Map.copyOf(fields);
        var receipt = metadata.receipt();
        StorageObjectScope.object("s3", tableRoot + "/metadata", receipt.uri());
        var original = IcebergPublicationMetadata.read(new InMemoryInputFile(receipt.uri(), metadata.bytes()));
        requireHead(original, tableUuid, tableRoot, snapshotId, roster);
        var identity = IcebergReadBinder.liveIdentity(original);
        var declaration = IcebergCatalogTables.declaration(table, original.schema(), original.properties(),
                Optional.of(identity));
        var schema = new ConnectorReadSchemaIdentity(identity, "iceberg.table-fields.v1", declaration.typedColumns(),
                FieldIdStability.NON_REUSABLE_NAMESPACE);
        var owner = new PhysicalSourceOwner(IcebergReadBinder.identity(original, null));
        return new ConnectorReadSelection(new Declaration(identity, receipt, original.currentSchemaId(),
                original.currentSnapshot().sequenceNumber()),
                new ConnectorTableReadMetadata(declaration, TableDeclarationEvidence.EXACT),
                IcebergStatisticsCollector.summaryEstimates(original.currentSnapshot()),
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(snapshotId), sourceIdentity(original, receipt),
                Optional.of(schema), Optional.empty(), Optional.of(owner));
    }

    @Override
    public RetainedWrite retainedWrite(UUID uuid, String root, long snapshot, Map<Integer, String> fields,
            MetadataObject metadata, String tenant, String versionBefore) {
        var table = original(uuid, root, metadata);
        requireHead(table, uuid, root, snapshot, fields);
        var current = table.currentSnapshot();
        var marker = current.summary();
        if (!IcebergReadBinder.currentVersion(table).token().equals(versionBefore)
                || !tenant.equals(marker.get(IcebergDistributedCommitMarker.TENANT_ID))) {
            throw new IllegalArgumentException("Iceberg parent belongs to a different version or tenant");
        }
        long base = Long.parseLong(marker.get(IcebergDistributedCommitMarker.BASE_SNAPSHOT_ID));
        if (base != (current.parentId() == null ? -1L : current.parentId())) {
            throw new IllegalArgumentException("Iceberg parent snapshot differs from the original write");
        }
        return new RetainedWrite(marker.get(IcebergDistributedCommitMarker.EXECUTION_ID),
                marker.get(IcebergDistributedCommitMarker.FINGERPRINT), base, current.sequenceNumber());
    }

    @Override
    public long snapshotSequence(ConnectorReadSelection selected) {
        if (!(selected.handle() instanceof Declaration declaration)) {
            throw new IllegalArgumentException("Not an original managed Iceberg declaration");
        }
        return declaration.sequence();
    }

    @Override
    public ConnectorSplit planSingleFile(SourceCatalogDeclaration catalog, SelectedTableRead selected,
            MetadataObject metadata, MetadataObject manifestList, MetadataObject manifest,
            MetadataReceipt data) throws IOException {
        if (!selected.deployment().equals(catalog.deployment()) || !selected.metadata().equals(metadata.receipt())
                || !catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(selected.tenant())) {
            throw new IllegalArgumentException("Missing selected managed Iceberg declaration");
        }
        var original = IcebergPublicationMetadata.read(
                new InMemoryInputFile(selected.metadata().uri(), metadata.bytes()));
        var snapshot = original.currentSnapshot();
        if (selected.name().table().contains("$") || selected.name().table().isBlank()
                || selected.name().schema().isBlank()
                || !IcebergReadBinder.liveIdentity(original).equals(selected.identity())
                || snapshot == null || snapshot.snapshotId() != selected.snapshot() || snapshot.schemaId() == null
                || snapshot.schemaId() != original.currentSchemaId()) {
            throw new IllegalArgumentException("Iceberg scan differs from the original table selection");
        }
        var name = new SchemaTableName(selected.name().schema(), selected.name().table());
        return IcebergManagedSplit.plan(catalog, name, original, metadata, manifestList, manifest, data);
    }

    private static void requireHead(TableMetadata original, UUID tableUuid, String tableRoot, long snapshotId,
            Map<Integer, String> fields) {
        var current = original.currentSnapshot();
        if (original.formatVersion() != 2 || !tableUuid.toString().equals(original.uuid())
                || !tableRoot.equals(original.location()) || current == null || current.snapshotId() != snapshotId
                || current.sequenceNumber() <= 0 || current.schemaId() == null
                || current.schemaId() != original.currentSchemaId()) {
            throw new IllegalArgumentException("Managed Iceberg head differs from the selected snapshot");
        }
        var columns = original.schema().columns();
        if (columns.size() != fields.size() || columns.stream().anyMatch(field ->
                field.fieldId() <= 0 || !field.name().equals(fields.get(field.fieldId())))) {
            throw new IllegalArgumentException("Managed Iceberg fields differ from the signed declaration");
        }
    }

    private static String sourceIdentity(TableMetadata original, MetadataReceipt receipt) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova.iceberg.managed-declaration.v1");
        Sha256Digests.updateUtf8Frame(digest, IcebergReadBinder.identity(original, original.currentSnapshot()));
        Sha256Digests.updateUtf8Frame(digest, receipt.uri());
        Sha256Digests.updateUtf8Frame(digest, receipt.revision().scopeSha256());
        Sha256Digests.updateUtf8Frame(digest, receipt.revision().versionId());
        Sha256Digests.updateUtf8Frame(digest, receipt.sha256());
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Deliberately not a split selector. A declaration cannot fall through to a live Iceberg scan. */
    private record Declaration(TableIdentity identity, MetadataReceipt receipt, int schema, long sequence)
            implements ConnectorTableHandle {
        @Override public Optional<TableIdentity> tableIdentity() { return Optional.of(identity); }
        @Override public OptionalInt declaredFormatVersion() { return OptionalInt.of(2); }
        @Override public OptionalInt declaredSchemaId() { return OptionalInt.of(schema); }
        @Override public Optional<String> declaredMetadataLocation() { return Optional.of(receipt.uri()); }
        @Override public String toString() { return "IcebergManagedDeclaration"; }
    }
}
