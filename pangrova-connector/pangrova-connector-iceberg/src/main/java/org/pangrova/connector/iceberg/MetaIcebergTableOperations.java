package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.iceberg.io.FileIO;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;

import java.util.Objects;

/**
 * Official Iceberg SDK TableOperations on top of Meta's bounded current
 * metadata-location CAS. The SDK writes the immutable metadata JSON itself;
 * Meta stores only namespace bindings and the current/previous location
 * pointer with an exact compare-and-set operation receipt.
 */
final class MetaIcebergTableOperations extends BaseMetastoreTableOperations {
    private final MetaIcebergCatalog owner;
    private final String catalogName;
    private final TableIdentifier identifier;
    private final String namespace;
    private final String table;

    private long observedHeadRevision;
    private String observedMetadataLocation;
    private String observedTableUuid;
    private ManagedTableCatalogAuthority.Table loaded;

    MetaIcebergTableOperations(MetaIcebergCatalog owner, TableIdentifier identifier) {
        this.owner = Objects.requireNonNull(owner, "owner");
        this.catalogName = owner.name();
        this.identifier = Objects.requireNonNull(identifier, "identifier");
        if (identifier.namespace().length() != 1) {
            throw new IllegalArgumentException("Managed Iceberg catalog supports one-level namespaces: " + identifier);
        }
        this.namespace = identifier.namespace().level(0);
        this.table = identifier.name();
    }

    @Override
    public FileIO io() {
        return owner.io();
    }

    @Override
    protected String tableName() {
        return catalogName + "." + identifier;
    }

    @Override
    protected void doRefresh() {
        // A failed explicit refresh must not make a subsequent current() serve stale data.
        requestRefresh();
        var actor = owner.actor();
        var observation = owner.observe(() -> owner.authority().table(actor, namespace, table));
        if (!observation.present()) {
            if (currentMetadataLocation() != null) {
                throw new NoSuchTableException("Failed to load table %s from managed Meta catalog %s",
                        identifier, catalogName);
            }
            disableRefresh();
            return;
        }
        if (observation.tables().size() != 1) {
            throw new ServiceUnavailableException("Managed Meta catalog returned malformed table observation for %s",
                    identifier);
        }
        var record = observation.tables().get(0);
        if (!namespace.equals(record.namespace()) || !table.equals(record.table())
                || (observedTableUuid != null && !observedTableUuid.equals(record.tableUuid()))
                || record.headRevision() < observedHeadRevision
                || (record.headRevision() == observedHeadRevision
                        && !record.metadataLocation().equals(observedMetadataLocation))) {
            throw invalidBinding();
        }
        // Iceberg skips the loader for the current URI. Validate that binding as well.
        if (record.metadataLocation().equals(currentMetadataLocation())
                && (loaded == null || !loaded.location().equals(record.location())
                        || loaded.formatVersion() != record.formatVersion())) {
            throw invalidBinding();
        }
        refreshFromMetadataLocation(record.metadataLocation(), null, 0, location -> {
            var metadata = TableMetadataParser.read(io(), location);
            if (!record.tableUuid().equals(metadata.uuid()) || !record.location().equals(metadata.location())
                    || record.formatVersion() != metadata.formatVersion()
                    || !record.metadataLocation().equals(metadata.metadataFileLocation())) {
                throw invalidBinding();
            }
            return metadata;
        });
        loaded = record;
        observedHeadRevision = record.headRevision();
        observedMetadataLocation = record.metadataLocation();
        observedTableUuid = record.tableUuid();
    }

    private ServiceUnavailableException invalidBinding() {
        return new ServiceUnavailableException("Invalid managed Iceberg metadata binding for %s", identifier);
    }

    @Override
    public TableOperations temp(TableMetadata uncommitted) {
        // A transaction can run expiration cleanup before committing the outer CAS.
        requireNoExpiration(uncommitted);
        return super.temp(uncommitted);
    }

    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {
        requireNoExpiration(metadata);
        super.commit(base, metadata);
    }

    private static void requireNoExpiration(TableMetadata metadata) {
        // Neither the cleanup level nor a caller-supplied deletion callback is in TableMetadata.
        if (metadata.changes().stream().anyMatch(MetadataUpdate.RemoveSnapshots.class::isInstance)) {
            throw unsupportedExpiration();
        }
    }

    static UnsupportedOperationException unsupportedExpiration() {
        return new UnsupportedOperationException(
                "Managed Meta Iceberg expiration requires the metadata-only maintenance procedure");
    }

    void commitMetadataOnlyExpiration(TableMetadata base, TableMetadata metadata) {
        super.commit(base, metadata);
    }

    @Override
    protected void doCommit(TableMetadata base, TableMetadata metadata) {
        var actor = owner.actor();
        // BaseMetastoreTableOperations deletes evicted metadata immediately after a successful CAS.
        // That history can still be referenced by readers or backups outside this SDK table.
        if (metadata.propertyAsBoolean(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED,
                TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED_DEFAULT)) {
            throw new UnsupportedOperationException("Managed Meta Iceberg catalogs cannot enable "
                    + TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED);
        }
        if (base == null) {
            var namespaceObservation = owner.observe(() -> owner.authority().namespace(actor, namespace));
            if (!namespaceObservation.present()) {
                throw new NoSuchNamespaceException("Cannot create table %s: namespace %s does not exist",
                        identifier, namespace);
            }
            if (namespaceObservation.namespaces().size() != 1
                    || !namespace.equals(namespaceObservation.namespaces().get(0).namespace())
                    || metadata.uuid() == null) {
                throw invalidBinding();
            }
            String newMetadataLocation;
            ManagedTableCatalogAuthority.Receipt receipt;
            if (owner.authority() instanceof ManagedTableCatalogAuthority.OriginalCreate original
                    && original.requiresOrdinaryOrigin(actor, namespace, table, metadata.location(), metadata.formatVersion())) {
                // The product store authors the SDK's exact initial bytes once. Do not first call SDK FileIO,
                // then guess which version at that key was ours.
                var draft = IcebergPublicationMetadata.initial(metadata);
                newMetadataLocation = draft.uri();
                receipt = original.createOrdinaryTable(actor, namespace, table, metadata.uuid(),
                        metadata.location(), newMetadataLocation, draft.bytes(), metadata.schema().columns().stream()
                                .collect(java.util.stream.Collectors.toUnmodifiableMap(
                                        org.apache.iceberg.types.Types.NestedField::fieldId,
                                        org.apache.iceberg.types.Types.NestedField::name)));
            } else {
                newMetadataLocation = writeNewMetadataIfRequired(true, metadata);
                receipt = owner.authority().createTable(actor, namespace, table,
                        metadata.uuid(), metadata.location(), newMetadataLocation, metadata.formatVersion());
            }
            requireApplied(receipt, "create table " + identifier, 1, newMetadataLocation);
            observedHeadRevision = receipt.headRevision();
            observedMetadataLocation = receipt.metadataLocation();
            observedTableUuid = metadata.uuid().toString();
            return;
        }
        String baseLocation = base.metadataFileLocation();
        if (baseLocation == null || !baseLocation.equals(observedMetadataLocation)) {
            throw new CommitFailedException(
                    "Cannot commit %s: metadata location %s has changed from %s",
                    identifier, baseLocation, observedMetadataLocation);
        }
        if (metadata.uuid() == null || !metadata.uuid().toString().equals(observedTableUuid)) {
            throw new CommitFailedException("Cannot commit %s: table UUID changed", identifier);
        }
        if (!base.location().equals(metadata.location())) {
            throw new UnsupportedOperationException("Managed Iceberg tables cannot change their storage root");
        }
        String newMetadataLocation = writeNewMetadataIfRequired(false, metadata);
        var receipt = owner.authority().commitTable(actor, namespace, table, observedTableUuid,
                observedHeadRevision, observedMetadataLocation, metadata.formatVersion(),
                newMetadataLocation);
        requireApplied(receipt, "commit table " + identifier, observedHeadRevision + 1, newMetadataLocation);
        observedHeadRevision = receipt.headRevision();
        observedMetadataLocation = receipt.metadataLocation();
    }

    private static void requireApplied(ManagedTableCatalogAuthority.Receipt receipt, String action,
            long expectedRevision, String expectedLocation) {
        if (receipt.outcome() == ManagedTableCatalogAuthority.Outcome.UNKNOWN) {
            // Iceberg cleans speculative manifests on ordinary service failures.
            // This pointer may already reference them, even after a lost reply.
            throw new CommitStateUnknownException(
                    new IllegalStateException("Unconfirmed " + action + ": " + receipt.detail()));
        }
        MetaIcebergCatalog.requireApplied(receipt, action);
        if (receipt.headRevision() != expectedRevision || !expectedLocation.equals(receipt.metadataLocation())) {
            throw new CommitStateUnknownException(
                    new IllegalStateException("Mismatched managed Iceberg receipt for " + action));
        }
    }
}
