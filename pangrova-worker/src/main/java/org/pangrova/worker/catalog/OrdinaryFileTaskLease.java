package org.pangrova.worker.catalog;

import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.write.LanceOrdinaryFilePlan;

import java.util.Arrays;
import java.util.function.Function;

/** An in-memory reference to the same immutable task already retained by the Worker; not a new admission. */
final class OrdinaryFileTaskLease {
    private final TaskRequest original;
    private final ObjectStoreExecutionBinding storage;

    private OrdinaryFileTaskLease(TaskRequest original, ObjectStoreExecutionBinding storage) {
        this.original = original;
        this.storage = storage;
    }

    static void requireInitialCreate(TaskRequest request) {
        org.pangrova.protocol.task.CanonicalTaskRequests.validateForAdmission(request);
        var write = request.getExecutionOptions().getWrite();
        var lance = write.getOutputBinding().getLance();
        LanceOrdinaryFilePlan.require(request);
        if (lance.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                || write.getFileFormat() != FileFormat.FILE_FORMAT_LANCE || !"INSERT".equals(write.getWriteMode())
                || !request.getAttempt().hasWorkerExecutionIdentity() || !request.getAttempt().hasExecutionOwner()) {
            throw new IllegalArgumentException("Expected an original issued Worker initial CREATE");
        }
        if (request.getSplitsCount() != 0 || request.getOperatorBindingsCount() != 0
                || request.hasCompactionStage() || request.hasCdcIngest() || request.hasCopySourceStagingCommandSha256()
                || request.getWorkerLocalStorageBindingsCount() != 0 || request.hasWorkerLocalCopyInput()) {
            throw new IllegalArgumentException("An ordinary output lease cannot authorize additional storage I/O");
        }
    }

    static OrdinaryFileTaskLease bind(TaskRequest original, ConnectorOutputTableHandle handle,
            Function<String, ObjectStoreExecutionBinding> resolve) {
        var write = original.getExecutionOptions().getWrite();
        var lance = write.getOutputBinding().getLance();
        var limits = handle.nativeDatasetFileLimits().orElseThrow();
        var source = handle.nativeDatasetFileSource().orElseThrow();
        var table = source.key().table();
        var target = new QualifiedTableName(lance.getCatalog().getCatalogName(), table.schema(), table.table());
        if (handle.nativeOriginalArrowInputAllocation().isPresent()
                || !lance.getOrdinaryFile().toBuilder().clearDataUri().clearTaskAttempt().build()
                        .equals(LanceOrdinaryFilePlan.template(limits))
                || !source.key().tenant().equals(original.getSecurity().getTenantId())
                || !target.toString().equals(write.getTargetTable()) || source.version() != 0
                || !source.datasetUri().equals(lance.getDatasetUri())
                || !Arrays.equals(source.schemaSha256(), lance.getSchemaFenceSha256().getDigest().toByteArray())) {
            throw new IllegalArgumentException("Original limits or source differ from the installed output handle");
        }
        NativeOutputAllocationValidation.validateLanceAllocation(lance, handle);
        var storage = resolve.apply(source.datasetUri());
        NativeStorageScopeResolver.requireLocation(storage, lance.getOrdinaryFile().getDataUri());
        NativeStorageScopeResolver.requireLocation(storage,
                source.datasetUri() + "/" + lance.getTransactionStagingPrefix());
        return new OrdinaryFileTaskLease(original, storage);
    }

    TaskRequest prepare(TaskRequest admitted) {
        if (!original.equals(admitted)) throw new IllegalArgumentException("Different original ordinary CREATE task");
        return admitted.toBuilder().addWorkerLocalStorageBindings(storage).build();
    }
}
