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
    boolean recognizes(TaskRequest request);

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

    /** Called only after the original catalog CAS has accepted this elected SDK inventory. */
    org.pangrova.connector.api.write.CommittedWrite committedWrite(IcebergOriginalWriteIntent intent);

    void recoverAcknowledged(SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog,
            CatalogWriteObjectReservation.Authority authority, CatalogWriteObjectReservation original)
            throws java.io.IOException;
}
