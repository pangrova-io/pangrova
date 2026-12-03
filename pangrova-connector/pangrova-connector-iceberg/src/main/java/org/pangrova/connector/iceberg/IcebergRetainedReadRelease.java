package org.pangrova.connector.iceberg;

import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.RetainedReadRelease;

import java.util.UUID;
import java.util.function.Supplier;

/** Exact JDBC metadata-pointer CAS over local files; never rebase a remove-by-name operation. */
final class IcebergRetainedReadRelease {
    private IcebergRetainedReadRelease() {}

    /** Read-only eligibility for the same official JDBC CAS and local FileIO used by release. */
    static boolean supportsOriginalRetention(Catalog catalog, Table table) {
        if (catalog.getClass() != JdbcCatalog.class || !(table instanceof HasTableOperations operations)
                || operations.operations().io().getClass() != HadoopFileIO.class
                || !IcebergRefOperations.isLocalAbsoluteLocation(table.location())) {
            return false;
        }
        var current = operations.operations().current();
        return current != null && IcebergRefOperations.isLocalAbsoluteLocation(current.metadataFileLocation());
    }

    static RetainedReadRelease.Receipt release(Catalog catalog, Supplier<Table> open,
            RetainedReadRelease.Request request, String tag) {
        // Hadoop's process-local lock and rename are not a cross-Coordinator CAS.
        // The exact official JDBC catalog compares the metadata pointer in SQL.
        if (catalog.getClass() != JdbcCatalog.class
                || !IcebergRefOperations.isLocalAbsoluteLocation(request.tableLocation())
                || !Sha256Digests.isSha256Hex(request.sourceIdentity())
                || !IcebergMaterializationSnapshotIdentity.token(request.selectedSnapshot(), request.sourceIdentity())
                        .equals(request.pin().snapshot().snapshotToken())) {
            throw unavailable("Exact release requires the original JDBC Iceberg selection");
        }
        var operations = operations(open.get());
        var base = operations.refresh();
        removeObservedReference(operations, base, request, tag);

        // Resolve the actual catalog table again, not a cached SDK reference.
        // This also handles a lost prior acknowledgement after snapshot expiry.
        var observed = operations(open.get()).refresh();
        requirePhysical(observed, request);
        if (observed.ref(tag) != null) {
            throw unavailable("Original retained Iceberg tag remains present");
        }
        return new RetainedReadRelease.Receipt(request.intentId(), request.pin(), request.selectedSnapshot(),
                UUID.fromString(observed.uuid()), observed.location(), observed.metadataFileLocation());
    }

    /** Commit exactly the observed metadata base; never retry a remove by name. */
    static void removeObservedReference(TableOperations operations, TableMetadata base,
            RetainedReadRelease.Request request, String tag) {
        requirePhysical(base, request);
        var existing = base.ref(tag);
        if (existing == null) return;
        requireOriginalReference(base, existing, request);
        try {
            operations.commit(base, TableMetadata.buildFrom(base).removeRef(tag).build());
        } catch (CommitFailedException | CommitStateUnknownException uncertain) {
            // No transport outcome is a release receipt. A subsequent retry
            // can prove fresh exact absence on the original table.
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Exact retained Iceberg tag removal has no confirmed outcome", uncertain);
        }
    }

    private static TableOperations operations(Table table) {
        if (!(table instanceof HasTableOperations selected)
                || selected.operations().io().getClass() != HadoopFileIO.class
                || !IcebergRefOperations.isLocalAbsoluteLocation(table.location())) {
            throw unavailable("Exact retained read release requires official JDBC catalog and local FileIO");
        }
        return selected.operations();
    }

    private static void requirePhysical(TableMetadata metadata, RetainedReadRelease.Request request) {
        if (metadata == null || !request.tableUuid().toString().equals(metadata.uuid())
                || !request.tableLocation().equals(metadata.location())
                || !IcebergRefOperations.isLocalAbsoluteLocation(metadata.location())
                || !IcebergRefOperations.isLocalAbsoluteLocation(metadata.metadataFileLocation())) {
            throw unavailable("Retained read release table identity or local metadata changed");
        }
    }

    private static void requireOriginalReference(TableMetadata base, SnapshotRef ref,
            RetainedReadRelease.Request request) {
        var snapshot = base.snapshot(request.selectedSnapshot());
        if (!ref.isTag() || ref.snapshotId() != request.selectedSnapshot()
                || !Long.valueOf(Long.MAX_VALUE).equals(ref.maxRefAgeMs()) || snapshot == null
                || !Sha256Digests.equalSha256(request.sourceIdentity(), IcebergReadBinder.identity(base, snapshot))) {
            throw unavailable("Retained Iceberg tag differs from its original held snapshot");
        }
    }

    private static MaterializationSourceException unavailable(String message) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED, message);
    }
}
