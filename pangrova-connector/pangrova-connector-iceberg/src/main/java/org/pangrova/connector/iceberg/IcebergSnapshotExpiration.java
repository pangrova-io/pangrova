package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;

/** Exact SDK snapshot metadata expiration; physical object reclamation is a separate lifecycle. */
final class IcebergSnapshotExpiration {
    private IcebergSnapshotExpiration() {}

    static int preview(Table table, int retainLast, Long olderThanMs) {
        var operations = operations(table);
        var base = operations.refresh();
        var selected = new BaseTable(new StaticTableOperations(base, operations.io()), table.name());
        // The official planner accounts for references, branches, defaults and retention.
        return configure(selected, retainLast, olderThanMs).apply().size();
    }

    static int commit(Catalog catalog, Table table, int retainLast, Long olderThanMs) {
        return prepare(catalog, table, retainLast, olderThanMs).commit();
    }

    static Prepared prepare(Catalog catalog, Table table, int retainLast, Long olderThanMs) {
        return prepare(catalog, table, retainLast, olderThanMs, java.util.Optional.empty(), () -> {});
    }

    static Prepared prepare(Catalog catalog, Table table, int retainLast, Long olderThanMs,
            java.util.Optional<org.pangrova.connector.api.metadata.ConnectorMaintenanceRun> run,
            Runnable requireAuthority) {
        IcebergDeclarationCommit.requireSupported(catalog, table);
        var operations = operations(table);
        var base = operations.refresh();
        if (run.isPresent() && !run.orElseThrow().versionBefore().equals(
                IcebergReadBinder.currentVersion(base).token())) {
            throw new IllegalStateException("Iceberg expiration differs from the admitted table version");
        }
        if (base.propertyAsBoolean(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED,
                TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED_DEFAULT)) {
            // This SDK commit option deletes old metadata independently of the expiration cleanup level.
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Iceberg metadata-only expiration requires metadata deletion after commit to be disabled");
        }
        var selected = new BaseTable(new StaticTableOperations(base, operations.io()), table.name());
        IcebergManifestCompatibility.requireAllRetained(selected);
        var exact = IcebergDeclarationTableOperations.forSnapshotExpiration(operations, base, requireAuthority);
        return new Prepared(configure(new BaseTable(exact, table.name()), retainLast, olderThanMs), exact);
    }

    /** The candidate remains bound to its single original SDK metadata base until acknowledgement. */
    static final class Prepared {
        private final ExpireSnapshots expiration;
        private final IcebergDeclarationTableOperations exact;

        private Prepared(ExpireSnapshots expiration, IcebergDeclarationTableOperations exact) {
            this.expiration = expiration;
            this.exact = exact;
        }

        int commit() {
            expiration.commit();
            return exact.acknowledgedExpiredSnapshotCount();
        }
    }

    private static TableOperations operations(Table table) {
        if (!(table instanceof HasTableOperations sdkTable)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Iceberg snapshot expiration requires SDK table metadata");
        }
        return sdkTable.operations();
    }

    private static ExpireSnapshots configure(Table table, int retainLast, Long olderThanMs) {
        IcebergSnapshotPinProvider.requirePermanentOwners(table);
        ExpireSnapshots expiration = table.expireSnapshots().retainLast(retainLast)
                .cleanupLevel(ExpireSnapshots.CleanupLevel.NONE).cleanExpiredMetadata(false);
        if (olderThanMs != null) expiration.expireOlderThan(olderThanMs);
        return expiration;
    }
}
