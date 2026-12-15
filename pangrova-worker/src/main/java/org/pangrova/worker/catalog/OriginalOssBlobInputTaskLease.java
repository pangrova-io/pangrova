package org.pangrova.worker.catalog;

import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OriginalArrowInputTaskIssuance;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;

/** Holds only the same original private input task and its own locally projected OSS write scope. */
final class OriginalOssBlobInputTaskLease {
    private final TaskRequest original;
    private final ObjectStoreExecutionBinding storage;

    private OriginalOssBlobInputTaskLease(TaskRequest original, ObjectStoreExecutionBinding storage) {
        this.original = original;
        this.storage = storage;
    }

    static boolean isOriginal(TaskRequest request) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding().getLance();
        return output.hasOriginalInputTask() && output.getDatasetUri().startsWith("oss://");
    }

    static OriginalArrowInputTaskIssuance requireOriginal(TaskRequest request) {
        if (!isOriginal(request) || request.getSplitsCount() != 0 || request.getOperatorBindingsCount() != 0
                || request.hasCompactionStage() || request.hasCdcIngest() || request.hasCopySourceStagingCommandSha256()
                || request.getWorkerLocalStorageBindingsCount() != 0 || request.hasWorkerLocalCopyInput()) {
            throw new IllegalArgumentException("Private original OSS Blob input cannot admit additional storage I/O");
        }
        return OriginalArrowInputTaskPlan.require(request);
    }

    static OriginalOssBlobInputTaskLease bind(TaskRequest original, ConnectorOutputTableHandle handle,
            ObjectStoreExecutionBinding storage) {
        var issued = requireOriginal(original);
        var write = original.getExecutionOptions().getWrite();
        var output = write.getOutputBinding().getLance();
        NativeOutputAllocationValidation.validateTask(original, handle);
        var table = handle.targetTable().orElseThrow();
        var target = new QualifiedTableName(output.getCatalog().getCatalogName(), table.schema(), table.table());
        if (handle.nativeOriginalArrowInputAllocation().isEmpty()
                || !target.toString().equals(write.getTargetTable())
                || !storage.getCatalog().equals(output.getCatalog())
                || !storage.getTenantId().equals(original.getSecurity().getTenantId())
                || !storage.hasQualifiedLanceOssBlobWrite() || storage.hasOrdinaryOssWritePolicy()
                || storage.hasQualifiedLanceOssBlobRead()
                || storage.getQualifiedLanceOssBlobWrite().getOwnerRole()
                    != org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite.OwnerRole.ORIGINAL_INPUT
                || !java.security.MessageDigest.isEqual(
                        storage.getQualifiedLanceOssBlobWrite().getRequestSha256().toByteArray(),
                        ProtocolChecksums.sha256(issued.toByteArray()).getDigest().toByteArray())) {
            throw new IllegalArgumentException(
                    "Original OSS Blob input differs from the installed connector allocation");
        }
        if (output.hasBaseSnapshot() && (!output.getBaseSnapshot().getTenantId().equals(storage.getTenantId())
                || !java.security.MessageDigest.isEqual(
                        output.getBaseSnapshot().getExactRevisionScopeSha256().toByteArray(),
                        storage.getQualifiedLanceOssBlobWrite().getScopeSha256().toByteArray()))) {
            throw new IllegalArgumentException("Original OSS Blob input differs from its accepted parent route");
        }
        WorkerStorageRevisionScope.requireOriginalBlobInputScope(issued.getStorageAuthority(), storage);
        issued.getObjectUrisList().forEach(uri -> NativeStorageScopeResolver.requireLocation(storage, uri));
        return new OriginalOssBlobInputTaskLease(original, storage);
    }

    TaskRequest prepare(TaskRequest admitted) {
        if (!original.equals(admitted)) throw new IllegalArgumentException("Different original OSS Blob input task");
        return admitted.toBuilder().addWorkerLocalStorageBindings(storage).build();
    }
}
