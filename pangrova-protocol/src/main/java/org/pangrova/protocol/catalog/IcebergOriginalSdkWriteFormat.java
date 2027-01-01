package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Explicit private original SDK write role. Iceberg SDK classes remain inside the format loader. */
@Internal
public interface IcebergOriginalSdkWriteFormat {
    /** JVM workspace reserved per issued writer before its task seal is calculated. */
    long requiredWorkerHeapBytes();

    /** Existing ordinary DDL for other shapes is not implicitly promoted to the original seed role. */
    default boolean supportsInitialSeed(org.pangrova.connector.api.metadata.table.ConnectorTableMetadata definition) {
        return false;
    }

    /** Format owns the official empty metadata bytes; no external object is touched during planning. */
    default IcebergInitialSeed initialSeed(SourceCatalogDeclaration declaration,
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata definition) {
        throw new UnsupportedOperationException("Original Iceberg CREATE role is not installed");
    }

    /** Original SDK planning at the exact source-issued physical root; no external I/O. */
    default IcebergInitialSeed initialSeed(SourceCatalogDeclaration declaration,
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata definition,
            IcebergInitialSeed.RootAllocation selected) {
        throw new UnsupportedOperationException("Original selected Iceberg CREATE role is not installed");
    }

    /** Reopen the exact selected immutable private draft, never plan replacement bytes or issue provider I/O. */
    default IcebergInitialSeed reopenInitialSeed(SourceCatalogDeclaration declaration,
            IcebergInitialSeed.RootAllocation selected,
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata authorizedDefinition,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            String metadataUri, String sha256, byte[] exactDraft) {
        throw new UnsupportedOperationException("Original selected Iceberg CREATE recovery is not installed");
    }

    /** Recheck the exact SDK seed against the current non-secret declaration before any physical submission. */
    default void requireInitialSeed(SourceCatalogDeclaration declaration, IcebergInitialSeed seed) {
        throw new UnsupportedOperationException("Original Iceberg CREATE role is not installed");
    }

    /** One actual original provider submission through the already bound DDL authority. */
    default CatalogObjectMembership.ExactReceipt writeInitialSeed(SourceCatalogDeclaration declaration,
            IcebergInitialSeed seed, CatalogWriteObjectReservation.Authority authority,
            Map<String, String> resolvedCatalog, Path drafts, long spoolLimit) throws java.io.IOException {
        throw new UnsupportedOperationException("Original Iceberg CREATE role is not installed");
    }

    /** Independent exact version readback and official empty metadata reopen. */
    default void verifyInitialSeed(SourceCatalogDeclaration declaration, IcebergInitialSeed seed,
            CatalogObjectMembership.ExactReceipt receipt, Map<String, String> resolvedCatalog)
            throws java.io.IOException {
        throw new UnsupportedOperationException("Original Iceberg CREATE role is not installed");
    }

    boolean recognizes(TaskRequest request);

    /** Decide from the signed connector output only, never a table-name convention. */
    default boolean requiresIdentityPartitionInventory(org.pangrova.protocol.v2.SerializedConnectorOutputHandle handle) {
        return false;
    }

    /** Exact closed foreground APPEND only. Default implementations cannot mint partitioned objects. */
    default java.util.Optional<IcebergIdentityAppendRoster> managedIdentityAppend(TaskRequest original) {
        return java.util.Optional.empty();
    }


    OriginalSdkWriteAdmission.Iceberg reopenWorker(TaskRequest request, SourceCatalogDeclaration declaration);

    default OriginalSdkWriteAdmission.Iceberg allocateWorker(TaskRequest request,
            SourceCatalogDeclaration declaration, IcebergOriginalWriteParent original) {
        var allocation = reopenWorker(request, declaration);
        original.requireAllocation(allocation.allocation());
        return allocation;
    }

    record WorkerResources(ConnectorOutputTableHandle handle, List<String> columns,
            ConnectorPageSinkProvider pageSinkProvider) {
        public WorkerResources {
            Objects.requireNonNull(handle);
            columns = List.copyOf(columns);
            Objects.requireNonNull(pageSinkProvider);
        }
    }

    WorkerResources workerResources(TaskRequest request, SourceCatalogDeclaration declaration,
            Map<String, String> resolvedCatalog, ConnectorSession session, IcebergTaskReadAccess authority,
            Path drafts, long spoolLimit);

    /** Only the separate explicitly qualified original CDC role can recognize a RowDelta task. */
    default boolean recognizesCdc(TaskRequest request) { return false; }

    default OriginalSdkWriteAdmission.IcebergCdc reopenCdcWorker(TaskRequest request,
            SourceCatalogDeclaration declaration) {
        throw new UnsupportedOperationException("Original Iceberg CDC SDK role is not installed");
    }

    default WorkerResources cdcWorkerResources(TaskRequest request, SourceCatalogDeclaration declaration,
            Map<String, String> resolvedCatalog, ConnectorSession session, IcebergTaskReadAccess authority,
            Path drafts, long spoolLimit) {
        throw new UnsupportedOperationException("Original Iceberg CDC SDK role is not installed");
    }

    /** Adopt the original acknowledged Worker winners by independently reading their full exact versions.
     * A filename, ETag, byte count or successful SDK metadata read is not sufficient. */
    default void verifyElectedAppendObjects(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan, Map<String, CatalogObjectMembership.Receipt> elected,
            Map<String, String> resolvedCatalog, Runnable requireCurrent) throws java.io.IOException {
        throw new UnsupportedOperationException("Original Iceberg Worker adoption is not installed");
    }

    /** Independently verify every explicit zero-row original APPEND receipt before its no-change decision. */
    default void verifyEmptyAppend(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan) {
        throw new UnsupportedOperationException("Original Iceberg empty APPEND role is not installed");
    }

    /** Independently confirm the original explicit empty SDK result before the existing no-change journal decision. */
    default void verifyEmptyCdc(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan) {
        throw new UnsupportedOperationException("Original Iceberg empty CDC role is not installed");
    }

    void verifyPlan(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan, String objectUri);

    IcebergCatalogPublication.Request prepare(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Authority authority, String baseUri,
            Map<String, CatalogObjectMembership.Receipt> admitted, Map<String, String> resolvedCatalog,
            Path drafts, long spoolLimit) throws java.io.IOException;

    IcebergCatalogPublication.Evidence verifyPublication(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration, CatalogWriteObjectReservation.Plan plan,
            IcebergCatalogPublication.Request request, Map<String, CatalogObjectMembership.Receipt> admitted,
            Map<String, String> resolvedCatalog) throws java.io.IOException;

    /** Dedicated frozen private output; ordinary APPEND permission/empty no-change never confer this role. */
    default void verifyPrivateMaterializationPlan(IcebergOriginalWriteIntent intent,SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan,String uri) {
        throw new UnsupportedOperationException("Original private materialization SDK writer is not installed");
    }

    /** Exact original Worker receipts, including an independently checked zero-row result. */
    default void verifyPrivateMaterializationWinners(IcebergOriginalWriteIntent intent,SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan,Map<String,CatalogObjectMembership.Receipt> elected,
            Map<String,String> resolvedCatalog,Runnable requireCurrent) throws java.io.IOException {
        throw new UnsupportedOperationException("Original private materialization Worker adoption is not installed");
    }

    /** The freshly authorized slot custodian stages a real positive snapshot even for a zero-row generation. */
    default IcebergCatalogPublication.Request preparePrivateMaterialization(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration,CatalogWriteObjectReservation.Authority authority,String originalBase,
            Map<String,CatalogObjectMembership.Receipt> admitted,Map<String,String> resolvedCatalog,Path drafts,long spoolLimit)
            throws java.io.IOException {
        throw new UnsupportedOperationException("Original private materialization metadata writer is not installed");
    }

    default IcebergCatalogPublication.Evidence verifyPrivateMaterialization(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration,CatalogWriteObjectReservation.Plan plan,IcebergCatalogPublication.Request candidate,
            Map<String,CatalogObjectMembership.Receipt> admitted,Map<String,String> resolvedCatalog) throws java.io.IOException {
        throw new UnsupportedOperationException("Original private materialization readback is not installed");
    }

    default org.pangrova.connector.api.write.CommittedWrite committedPrivateMaterialization(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration,CatalogWriteObjectReservation.Plan plan) {
        throw new UnsupportedOperationException("Original private materialization receipt is not installed");
    }

    /** Called only after the original catalog CAS has accepted this elected SDK inventory. */
    org.pangrova.connector.api.write.CommittedWrite committedWrite(IcebergOriginalWriteIntent intent);

    /** No writer handle, external catalog, SQL or task replay. Only independently granted exact original members. */
    default IcebergCatalogPublication.Evidence reopenOriginalSdk(IcebergSdkReopen.Input source,IcebergSdkReopen.Reader reader,Runnable current) throws java.io.IOException{
        throw new UnsupportedOperationException("Independent Iceberg SDK verifier is not installed");
    }

    void recoverAcknowledged(SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog,
            CatalogWriteObjectReservation.Authority authority, CatalogWriteObjectReservation original)
            throws java.io.IOException;
}
