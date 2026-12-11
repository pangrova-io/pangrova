package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.OrdinaryDatasetFileIssuance;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.write.LanceOrdinaryFilePlan;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.function.Function;

/** An in-memory reference to the same immutable task already retained by the Worker; not a new admission. */
final class OrdinaryFileTaskLease {
    private final TaskRequest original;
    private final ObjectStoreExecutionBinding storage;

    private OrdinaryFileTaskLease(TaskRequest original, ObjectStoreExecutionBinding storage) {
        this.original = original;
        this.storage = storage;
    }

    static void requireOriginal(TaskRequest request) {
        org.pangrova.protocol.task.CanonicalTaskRequests.validateForAdmission(request);
        var write = request.getExecutionOptions().getWrite();
        var lance = write.getOutputBinding().getLance();
        LanceOrdinaryFilePlan.require(request);
        requireOrdinaryOperation(lance);
        if (write.getFileFormat() != FileFormat.FILE_FORMAT_LANCE || !"INSERT".equals(write.getWriteMode())
                || !request.getAttempt().hasWorkerExecutionIdentity() || !request.getAttempt().hasExecutionOwner()) {
            throw new IllegalArgumentException("Expected an original issued ordinary Worker task");
        }
        if (request.getSplitsCount() != 0 || request.getOperatorBindingsCount() != 0
                || request.hasCompactionStage() || request.hasCdcIngest() || request.hasCopySourceStagingCommandSha256()
                || request.getWorkerLocalStorageBindingsCount() != 0 || request.hasWorkerLocalCopyInput()) {
            throw new IllegalArgumentException("An ordinary output lease cannot authorize additional storage I/O");
        }
    }

    static void requireOrdinaryOperation(LanceWriteBinding output) {
        boolean initial = output.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                && output.getExpectedReadVersion() == 0 && !output.hasBaseSnapshot()
                && !output.getOrdinaryFile().hasBaseManifest();
        boolean append = output.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                && output.getExpectedReadVersion() > 0 && output.hasBaseSnapshot()
                && output.getBaseSnapshot().getVersion() == output.getExpectedReadVersion()
                && output.getOrdinaryFile().hasBaseManifest();
        if (!output.hasOrdinaryFile() || !(initial || append)) {
            throw new IllegalArgumentException("Ordinary write has no original initial or accepted append allocation");
        }
    }

    /** Derives the original local expected wire, never trusts a received version or digest to create authority. */
    static OrdinaryDatasetFileIssuance template(ConnectorOutputTableHandle handle) {
        var template = LanceOrdinaryFilePlan.template(handle.nativeDatasetFileLimits().orElseThrow()).toBuilder();
        var accepted = handle.acceptedWriteBaseSnapshot();
        var revision = handle.nativeDatasetFileBaseRevision();
        if (accepted.isPresent() != revision.isPresent()) {
            throw new IllegalArgumentException("Installed ordinary handle has incomplete original accepted receipt");
        }
        if (accepted.isPresent()) {
            var base = accepted.orElseThrow();
            var receipt = new CatalogObjectMembership.ExactReceipt(
                    base.datasetUri() + "/" + base.manifestRelativePath(),
                    revision.orElseThrow(), HexFormat.of().formatHex(base.manifestSha256()));
            template.setBaseManifest(baseManifest(base, receipt));
        }
        return template.build();
    }

    static LanceReadObjectReceipt baseManifest(AcceptedSourceSnapshot accepted,
            CatalogObjectMembership.ExactReceipt receipt) {
        var scope = new CatalogObjectMembership.Scope(accepted.exactRevisionScopeSha256(), accepted.datasetUri());
        receipt.toMembershipReceipt(scope);
        if (receipt.revision().provider() != StorageObjectScope.requireRemoteProvider(accepted.datasetUri())
                || receipt.revision().sizeBytes() != accepted.manifestSize()
                || !"V2".equals(accepted.namingScheme())
                || accepted.acceptedOriginRevision() != accepted.deployment().revision()
                || !receipt.uri().equals(accepted.datasetUri() + "/" + accepted.manifestRelativePath())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(receipt.sha256(),
                        HexFormat.of().formatHex(accepted.manifestSha256()))) {
            throw new IllegalArgumentException(
                    "Ordinary retained manifest differs from the original accepted identity");
        }
        return LanceReadObjectReceipt.newBuilder().setRelativePath(accepted.manifestRelativePath())
                .setRevision(ObjectRevisionCodec.encode(receipt.revision()))
                .setContentSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(accepted.manifestSha256()))).build();
    }

    /** The actual current local deployment re-derives the original frozen encryption scope, not a caller hint. */
    static void requireBaseStorage(LanceWriteBinding output, ObjectStoreExecutionBinding local) {
        if (!output.hasBaseSnapshot()) return;
        var base = output.getBaseSnapshot();
        var scope = WorkerStorageRevisionScope.ordinaryScope(output.getDatasetUri(), local);
        if (!local.getTenantId().equals(base.getTenantId())
                || !local.hasCatalog() || !local.getCatalog().equals(base.getCatalog())
                || !scope.equals(base.getExactRevisionScopeSha256())
                || !scope.equals(output.getOrdinaryFile().getBaseManifest().getRevision().getScopeSha256())) {
            throw new IllegalArgumentException("Original accepted manifest differs from the installed provider policy");
        }
        NativeStorageScopeResolver.requireLocation(local,
                output.getDatasetUri() + "/" + base.getManifestRelativePath());
    }

    static OrdinaryFileTaskLease bind(TaskRequest original, ConnectorOutputTableHandle handle,
            Function<String, ObjectStoreExecutionBinding> resolve) {
        var write = original.getExecutionOptions().getWrite();
        var lance = write.getOutputBinding().getLance();
        var source = handle.nativeDatasetFileSource().orElseThrow();
        var table = source.key().table();
        var target = new QualifiedTableName(lance.getCatalog().getCatalogName(), table.schema(), table.table());
        if (handle.nativeOriginalArrowInputAllocation().isPresent()
                || !lance.getOrdinaryFile().toBuilder().clearDataUri().clearDataUris().clearTaskAttempt().build()
                        .equals(template(handle))
                || !source.key().tenant().equals(original.getSecurity().getTenantId())
                || !target.toString().equals(write.getTargetTable())
                || source.version() != lance.getExpectedReadVersion()
                || !source.datasetUri().equals(lance.getDatasetUri())
                || !Arrays.equals(source.schemaSha256(), lance.getSchemaFenceSha256().getDigest().toByteArray())) {
            throw new IllegalArgumentException("Original limits or source differ from the installed output handle");
        }
        requireOrdinaryOperation(lance);
        NativeOutputAllocationValidation.validateLanceAllocation(lance, handle);
        var storage = resolve.apply(source.datasetUri());
        WorkerStorageRevisionScope.ordinaryScope(source.datasetUri(), storage);
        requireBaseStorage(lance, storage);
        for (String location : LanceOrdinaryFilePlan.locations(lance.getOrdinaryFile())) {
            NativeStorageScopeResolver.requireLocation(storage, location);
        }
        NativeStorageScopeResolver.requireLocation(storage,
                source.datasetUri() + "/" + lance.getTransactionStagingPrefix());
        return new OrdinaryFileTaskLease(original, storage);
    }

    TaskRequest prepare(TaskRequest admitted) {
        if (!original.equals(admitted)) throw new IllegalArgumentException("Different original ordinary write task");
        return admitted.toBuilder().addWorkerLocalStorageBindings(storage).build();
    }
}
