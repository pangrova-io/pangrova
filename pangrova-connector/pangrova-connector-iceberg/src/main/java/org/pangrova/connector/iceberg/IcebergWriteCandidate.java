package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Private coordinator-side SDK write stage. Never commits the external catalog or deletes another physical object. */
@Internal
public final class IcebergWriteCandidate {
    private IcebergWriteCandidate() {}

    /**
     * Receives the original authority, actual journal winners and their independently verified receipts.
     * A deterministic per-intent candidate address recovers a previously acknowledged stage without another PUT.
     */
    public static IcebergCatalogPublication.Request prepare(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration, CatalogWriteObjectReservation.Authority authority,
            String baseUri, Map<String, CatalogObjectMembership.Receipt> admitted,
            ObjectStoreAccessorProvider owner, Path spool, IcebergReservedFileIO.Limits limits) throws IOException {
        Objects.requireNonNull(owner);
        return prepareBound(intent, declaration, IcebergReservedObjectWriter.BoundLedger.bind(authority, owner),
                baseUri, admitted, owner, spool, limits);
    }

    static IcebergCatalogPublication.Request prepareBound(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration, IcebergReservedObjectWriter.BoundLedger ledger,
            String baseUri, Map<String, CatalogObjectMembership.Receipt> admitted,
            ObjectStoreAccessorProvider owner, Path spool, IcebergReservedFileIO.Limits limits) throws IOException {
        return prepareBound(intent,declaration,ledger,baseUri,admitted,owner,spool,limits,false);
    }

    static IcebergCatalogPublication.Request prepareBound(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration,IcebergReservedObjectWriter.BoundLedger ledger,
            String baseUri,Map<String,CatalogObjectMembership.Receipt> admitted,ObjectStoreAccessorProvider owner,
            Path spool,IcebergReservedFileIO.Limits limits,boolean privateRefresh) throws IOException {
        IcebergOutputTableHandle handle;
        ObjectLocation location;
        CatalogWriteObjectReservation.Plan plan;
        IcebergPublicationOperation operation;
        try {
            plan = ledger.plan();
            IcebergReservedWritePlan.verify(intent, declaration, plan, baseUri);
            handle = IcebergReservedWritePlan.verifiedHandle(intent, declaration, plan);
            if(privateRefresh)IcebergSdkOriginalWriteFormat.requirePrivateHandle(intent,declaration,plan,baseUri);
            operation = intent.cdcSource() == null
                    ? IcebergPublicationOperation.require(intent.writeMode(), plan.baseSnapshot()) : null;
            IcebergWriteFiles.requireOriginalAppendReceipts(intent, plan, admitted);
            location = IcebergReservedWritePlan.location(declaration, plan.scope().tableRoot());
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
        try (var io = IcebergReservedFileIO.openBound(ledger, location, owner, spool, limits, admitted)) {
            var base = IcebergPublicationMetadata.read(io, baseUri);
            var operations = new CandidateOperations(io, base, candidateUri(plan, base));
            var table = new BaseTable(new IcebergDeclarationTableOperations(operations, handle),
                    plan.qualifiedTable());
            // Force declaration validation before the recovery branch or any SDK metadata write.
            table.schema();
            long snapshot = base.currentSnapshot() == null ? -1 : base.currentSnapshot().snapshotId();
            if (snapshot != plan.baseSnapshot() || !baseUri.equals(base.metadataFileLocation())) {
                throw new IllegalArgumentException("Iceberg candidate differs from the original exact base");
            }
            var cdc = operation == null ? IcebergCdcWriteFiles.original(intent, handle, table) : null;
            var winners = cdc == null ? IcebergWriteFiles.original(intent, handle, table, operation,privateRefresh) : cdc.data();
            requireReceipts(winners, admitted, io);
            if (cdc != null) requireReceipts(cdc.deletes(), admitted, io);
            var request = new IcebergCatalogPublication.Request(baseUri, operations.uri);
            if (admitted.containsKey(operations.uri)) {
                // A verified candidate is immutable; the publication verifier will reparse its complete closure.
                io.freeze();
                return request;
            }
            if (snapshot == -1 && operation == IcebergPublicationOperation.APPEND
                    && admitted.keySet().stream().anyMatch(uri -> !uri.equals(baseUri)
                        && uri.startsWith(plan.scope().tableRoot() + "/metadata/"))) {
                // An earlier SDK call submitted a manifest, but never acknowledged the final metadata.
                // A new SDK append would generate new manifest names and a new snapshot, not replay the original.
                throw new IllegalStateException("Incomplete original first APPEND cannot be replanned");
            }
            if (cdc != null) {
                IcebergCdcWriteFiles.commit(table, handle, cdc, intent.commitContext());
            } else if (operation == IcebergPublicationOperation.APPEND) {
                IcebergWriteCommitter.appendFiles(table, handle, winners, intent.commitContext());
            } else if (operation == IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE) {
                IcebergWriteCommitter.overwriteFiles(table, handle, winners, intent.commitContext());
            } else {
                throw new IllegalStateException("Unqualified exact Iceberg SDK write operation");
            }
            if (!operations.committed) throw new IllegalStateException("Iceberg SDK did not stage its metadata");
            if(privateRefresh && (operations.current().currentSnapshot()==null
                    ||operations.current().currentSnapshot().snapshotId()<=0
                    ||operations.current().currentSnapshot().sequenceNumber()!=1)){
                throw new IllegalStateException("Original private SDK append did not author its first positive snapshot");
            }
            io.freeze();
            return request;
        }
    }

    static String candidateUri(CatalogWriteObjectReservation.Plan plan, TableMetadata base) {
        long version = base.nextSequenceNumber();
        if (version <= 0 || version > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Iceberg SDK candidate metadata sequence is outside its bound");
        }
        return plan.scope().tableRoot() + "/metadata/" + String.format(Locale.ROOT, "%05d-%s%s",
                version, plan.fingerprint(), IcebergPublicationMetadata.extension(base));
    }

    private static void requireReceipts(java.util.List<? extends org.apache.iceberg.ContentFile<?>> winners,
            Map<String, CatalogObjectMembership.Receipt> admitted, IcebergReservedFileIO io) {
        for (var winner : winners) {
            var receipt = admitted.get(winner.location());
            if (receipt == null || receipt.bytes() != winner.fileSizeInBytes()
                    || !io.newInputFile(winner.location(), winner.fileSizeInBytes()).exists()) {
                throw new IllegalArgumentException("Iceberg winner has no admitted exact physical receipt");
            }
        }
    }

    /** The SDK's commit callback authors exactly one immutable candidate, not a catalog pointer. */
    static final class CandidateOperations implements TableOperations {
        private final IcebergReservedFileIO io;
        private final String uri;
        private TableMetadata current;
        private boolean committed;

        CandidateOperations(IcebergReservedFileIO io, TableMetadata base, String uri) {
            this.io = io;
            current = base;
            this.uri = uri;
        }

        @Override public TableMetadata current() { return current; }
        @Override public TableMetadata refresh() { return current; }
        @Override public FileIO io() { return io; }
        @Override public LocationProvider locationProvider() {
            return LocationProviders.locationsFor(current.location(), current.properties());
        }
        @Override public String metadataFileLocation(String fileName) {
            return current.location() + "/metadata/" + fileName;
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            if (committed || current != base) {
                throw new IllegalStateException("Iceberg staged metadata base or ownership changed");
            }
            IcebergPublicationMetadata.requireWritable(metadata, uri);
            TableMetadataParser.write(metadata, io.newOutputFile(uri));
            current = IcebergPublicationMetadata.read(io, uri);
            committed = true;
        }
    }
}
