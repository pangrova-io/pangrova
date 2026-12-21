package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OrdinaryOssWritePolicy.ServerSideEncryption;
import org.pangrova.protocol.v2.QualifiedManagedOssParquetRead;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Map;

/** Projects a single managed table's exact read grant without opening a mutable connector or a writer. */
final class ManagedOssParquetRead {
    private final TaskRequest task;
    private final ByteString taskSha256;
    private final boolean hasIndexes;

    ManagedOssParquetRead(TaskRequest original) {
        if (original.getSplitsCount() == 0 || !original.getSplitsList().stream()
                .allMatch(ExactSourceReadContract::isManagedOssParquetRead)) {
            throw new IllegalArgumentException("Managed OSS requires its own exact Parquet read");
        }
        task = original;
        taskSha256 = CanonicalTaskAdmissionSeals.create(original).getCanonicalRequestChecksum().getDigest();
        hasIndexes = task.getSplitsList().stream()
                .anyMatch(split -> split.getFileDetail().getIndexEvalHintsCount() != 0);
    }

    static CatalogControlLease acquire(TaskRequest original, WorkerCatalogRegistry catalogs) {
        var read = new ManagedOssParquetRead(original);
        var catalog = original.getSplits(0).getCatalog();
        String tenant = original.getSecurity().getTenantId();
        var declaration = catalogs.acquirePrivateDeclaration(catalog, tenant,
                selected -> read.requireRoute(selected.properties()));
        boolean transferred = false;
        try {
            var selected = declaration.declaration();
            var storage = read.project(selected.declaration().properties(), selected.resolved());
            var lease = new CatalogControlLease(declaration::close, storage);
            transferred = true;
            return lease;
        } finally {
            if (!transferred) declaration.close();
        }
    }

    static void requireCurrent(TaskRequest task, CurrentOwner owner) {
        var attempt = task.getAttempt();
        if (!owner.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || task.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Managed OSS read lost its original Worker or deadline");
        }
        owner.verifyCurrentOwner(attempt);
    }

    private void requireRoute(Map<String, String> raw) {
        CatalogStorageRoutingContract.requireOssRouting(raw);
        if (!raw.getOrDefault("warehouse", "").startsWith("oss://")
                || !"true".equals(raw.get("native.storage.oss.tls-enabled"))) {
            throw new SecurityException("Managed OSS Parquet reads require the original TLS warehouse");
        }
        if (hasIndexes) CatalogStorageRoutingContract.originalOssEncryptionOptions(raw);
    }

    ObjectStoreExecutionBinding project(Map<String, String> raw, Map<String, String> resolved) {
        var first = task.getSplits(0);
        var storage = NativeStorageScopeResolver.createOssCandidate(
                first.getCatalog(), task.getSecurity().getTenantId(), resolved);
        if (!storage.getOss().getTlsEnabled() || task.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new SecurityException("Managed OSS Parquet read lost its TLS route or deadline");
        }
        var read = QualifiedManagedOssParquetRead.newBuilder().setTaskSha256(taskSha256)
                .setScopeSha256(first.getExactSourceRevision().getScopeSha256());
        if (hasIndexes) {
            // Only the index route includes the catalog's encryption fields. Never project a write policy.
            var options = CatalogStorageRoutingContract.originalOssEncryptionOptions(raw);
            if (!options.equals(CatalogStorageRoutingContract.originalOssEncryptionOptions(resolved))) {
                throw new SecurityException("Scalar index encryption differs from the installed OSS catalog");
            }
            read.setServerSideEncryption(ServerSideEncryption.valueOf(options.get("sse-type")))
                    .setKmsKeyId(options.get("sse-kms-key-id"));
        }
        return storage.toBuilder().setQualifiedManagedOssParquetRead(read).build();
    }

    static void requireExclusiveRole(ObjectStoreExecutionBinding storage) {
        var read = storage.getQualifiedManagedOssParquetRead();
        var route = storage.toBuilder().clearQualifiedManagedOssParquetRead().build();
        if (!route.hasOss() || !NativeStorageScopeResolver.isUnqualifiedRoute(route)
                || !read.getUnknownFields().asMap().isEmpty()
                || read.getTaskSha256().size() != 32 || read.getScopeSha256().size() != 32) {
            throw new SecurityException("Managed OSS Parquet requires an exclusive original read grant");
        }
    }
}
