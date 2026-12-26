package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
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
        observedHeadRevision = record.headRevision();
        observedMetadataLocation = record.metadataLocation();
        observedTableUuid = record.tableUuid();
        refreshFromMetadataLocation(record.metadataLocation());
    }

    @Override
    protected void doCommit(TableMetadata base, TableMetadata metadata) {
        var actor = owner.actor();
        boolean newTable = base == null;
        String newMetadataLocation = writeNewMetadataIfRequired(newTable, metadata);
        if (newTable) {
            var namespaceObservation = owner.observe(() -> owner.authority().namespace(actor, namespace));
            if (!namespaceObservation.present()) {
                throw new NoSuchNamespaceException("Cannot create table %s: namespace %s does not exist",
                        identifier, namespace);
            }
            var receipt = owner.authority().createTable(actor, namespace, table,
                    metadata.uuid().toString(), metadata.location(), newMetadataLocation,
                    metadata.formatVersion());
            requireApplied(receipt, "create table " + identifier);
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
        var receipt = owner.authority().commitTable(actor, namespace, table, observedTableUuid,
                observedHeadRevision, observedMetadataLocation, metadata.formatVersion(),
                newMetadataLocation);
        requireApplied(receipt, "commit table " + identifier);
        observedHeadRevision = receipt.headRevision();
        observedMetadataLocation = receipt.metadataLocation();
    }

    private static void requireApplied(ManagedTableCatalogAuthority.Receipt receipt, String action) {
        switch (receipt.outcome()) {
            case APPLIED -> {
                return;
            }
            case CONFLICT -> throw new CommitFailedException(
                    "Managed Meta catalog compare-and-set conflict during %s", action);
            case DENIED -> throw new NotAuthorizedException(
                    "Managed Meta catalog denied %s", action);
            case UNAVAILABLE -> throw new ServiceUnavailableException(
                    "Managed Meta catalog authority unavailable during %s", action);
            default -> throw new IllegalStateException("Unknown managed Meta catalog mutation outcome");
        }
    }
}
