package org.pangrova.protocol.write;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OrdinaryDatasetFileIssuance;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;
import java.util.HexFormat;
import java.util.Optional;

/** Original ordinary managed Dataset allocation. No storage or task admission authority. */
public final class LanceOrdinaryFilePlan {
    private static final long MAXIMUM_FILE_BYTES = 64L * 1024 * 1024;
    private static final long MAXIMUM_TRANSACTION_BYTES = 1024 * 1024;

    private LanceOrdinaryFilePlan() {}

    /** Encode the connector-owned bounds before a dispatch attempt exists. */
    public static OrdinaryDatasetFileIssuance template(NativeDatasetFileLimits limits) {
        Objects.requireNonNull(limits, "limits");
        return OrdinaryDatasetFileIssuance.newBuilder().setMaximumFileBytes(limits.maximumFileBytes())
                .setMaximumTransactionBytes(limits.maximumTransactionBytes())
                .setWriterCacheBytes(limits.writerCacheBytes()).build();
    }

    /** Original logical APPEND includes one exact accepted manifest receipt, not credentials. */
    public static OrdinaryDatasetFileIssuance template(NativeDatasetFileLimits limits, LanceWriteBinding binding,
            Optional<ExactObjectRevision> baseRevision) {
        var file = template(limits).toBuilder();
        if (baseRevision.isPresent()) {
            var accepted = binding.getBaseSnapshot();
            file.setBaseManifest(LanceReadObjectReceipt.newBuilder().setRelativePath(accepted.getManifestRelativePath())
                    .setRevision(ObjectRevisionCodec.encode(baseRevision.orElseThrow()))
                    .setContentSha256(accepted.getManifestSha256()));
        }
        requireBaseManifest(binding, file.build());
        return file.build();
    }

    private static void requireBaseManifest(LanceWriteBinding binding, OrdinaryDatasetFileIssuance file) {
        if (binding.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE) {
            if (file.hasBaseManifest() || binding.hasBaseSnapshot()) {
                throw new IllegalArgumentException("Original CREATE cannot carry an APPEND manifest");
            }
            return;
        }
        if (binding.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                || !binding.hasBaseSnapshot() || !file.hasBaseManifest()) {
            throw new IllegalArgumentException("Ordinary APPEND requires its exact original accepted manifest");
        }
        var accepted = SourceSnapshotCodec.decode(binding.getBaseSnapshot(), binding.getCatalog());
        var manifest = file.getBaseManifest();
        var receipt = ObjectRevisionCodec.decode(manifest.getRevision());
        if (!manifest.getUnknownFields().asMap().isEmpty() || !manifest.hasRevision()
                || !manifest.getRelativePath().equals(accepted.manifestRelativePath())
                || !manifest.getContentSha256().equals(binding.getBaseSnapshot().getManifestSha256())
                || receipt.provider() != StorageType.OSS || receipt.sizeBytes() != accepted.manifestSize()
                || receipt.sizeBytes() > 8L * 1024 * 1024
                || !receipt.scopeSha256().equals(accepted.exactRevisionScopeSha256())
                || !("/" + receipt.objectKey()).equals(java.net.URI.create(
                        accepted.datasetUri() + "/" + accepted.manifestRelativePath()).getRawPath())) {
            throw new IllegalArgumentException("Ordinary APPEND manifest differs from its exact accepted base");
        }
    }

    /** The original fenced attempt assigns the unique file; template limits cannot be enlarged. */
    static TaskRequest bind(TaskRequest request) {
        var write = request.getExecutionOptions().getWrite();
        var output = write.getOutputBinding();
        var lance = output.getLance();
        var file = lance.getOrdinaryFile();
        if (file.hasTaskAttempt() || !file.getDataUri().isEmpty()) {
            require(request);
            return request;
        }
        var bound = expected(request, lance, file);
        var planned = request.toBuilder().setExecutionOptions(request.getExecutionOptions().toBuilder()
                .setWrite(write.toBuilder().setOutputBinding(output.toBuilder().setLance(bound)))).build();
        require(planned);
        return planned;
    }

    /** The same exact V156 fact is used at dispatch and by the original source owner. */
    public static PhysicalWriteIssuance inventory(TaskRequest request) {
        var issued = require(request);
        var write = request.getExecutionOptions().getWrite();
        var lance = write.getOutputBinding().getLance();
        var catalog = lance.getCatalog();
        var hex = HexFormat.of();
        return new PhysicalWriteIssuance(request.getSecurity().getTenantId(), catalog.getConnectorProvider(),
                catalog.getCatalogName(), catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(),
                write.getTargetTable(), hex.formatHex(lance.getOutputHandle().getPayloadChecksum()
                        .getDigest().toByteArray()), lance.getExpectedReadVersion(), lance.getWriteId(),
                lance.getGeneration(), issued.getDataUri(),
                hex.formatHex(ProtocolChecksums.sha256(issued.toByteArray()).getDigest().toByteArray()),
                java.util.List.of(), new PhysicalWriteIssuance.OrdinaryTransaction(
                        lance.getDatasetUri() + "/" + lance.getTransactionStagingPrefix(),
                        issued.getMaximumTransactionBytes()));
    }

    /** Reopen only the original metadata; no provider lookup or authorization is performed. */
    public static OrdinaryDatasetFileIssuance require(TaskRequest request) {
        var lance = request.getExecutionOptions().getWrite().getOutputBinding().getLance();
        var file = lance.getOrdinaryFile();
        var template = file.toBuilder().clearTaskAttempt().clearDataUri().build();
        if (!file.hasTaskAttempt() || !lance.equals(expected(request, lance, template))) {
            throw new IllegalArgumentException("Ordinary Dataset file differs from the original attempt");
        }
        return file;
    }

    private static LanceWriteBinding expected(TaskRequest request, LanceWriteBinding lance,
            OrdinaryDatasetFileIssuance template) {
        requireShape(request, lance, template);
        var prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), request.getAttempt());
        var name = prefix.substring(prefix.lastIndexOf('/') + 1) + ".lance";
        var uri = StorageObjectScope.object("oss", lance.getDatasetUri(), lance.getDatasetUri() + "/data/" + name);
        return lance.toBuilder().setTransactionStagingPrefix(prefix).setOrdinaryFile(template.toBuilder()
                .setTaskAttempt(request.getAttempt()).setDataUri(uri)).build();
    }

    private static void requireShape(TaskRequest request, LanceWriteBinding lance, OrdinaryDatasetFileIssuance file) {
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE || !lance.hasOrdinaryFile()
                || lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask()
                || !lance.hasCatalog() || lance.getWriteId().isBlank() || lance.getGeneration().isBlank()
                || !ordinaryOperation(request, lance)) {
            throw new IllegalArgumentException("Ordinary Dataset file requires its original connector allocation");
        }
        requireOutput(lance);
        requireBaseManifest(lance, file);
        requireLimits(file);
        requireGrant(request, file);
    }

    private static void requireOutput(LanceWriteBinding lance) {
        if (!lance.hasOutputHandle() || lance.getOutputHandle().getPayload().isEmpty()
                || !ProtocolChecksums.sha256(lance.getOutputHandle().getPayload())
                        .equals(lance.getOutputHandle().getPayloadChecksum())
                || lance.getWriteColumnNamesCount() == 0
                || !lance.getWriteColumnNamesList().equals(lance.getOutputHandle().getWriteColumnNamesList())
                || !lance.hasSchemaFenceSha256()
                || lance.getSchemaFenceSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || lance.getSchemaFenceSha256().getDigest().size() != 32) {
            throw new IllegalArgumentException("Ordinary Dataset file requires its original connector output");
        }
    }

    private static void requireLimits(OrdinaryDatasetFileIssuance file) {
        if (file.getMaximumFileBytes() <= 0 || file.getMaximumFileBytes() > MAXIMUM_FILE_BYTES
                || file.getMaximumTransactionBytes() <= 0
                || file.getMaximumTransactionBytes() > MAXIMUM_TRANSACTION_BYTES
                || file.getWriterCacheBytes() <= 0 || file.getWriterCacheBytes() > file.getMaximumFileBytes()) {
            throw new IllegalArgumentException("Invalid bounded ordinary Dataset file limits");
        }
    }

    private static void requireGrant(TaskRequest request, OrdinaryDatasetFileIssuance file) {
        var grant = request.getResourceGrant();
        long total = Math.addExact(file.getMaximumFileBytes(), file.getMaximumTransactionBytes());
        long baseBytes = file.hasBaseManifest() ? file.getBaseManifest().getRevision().getSizeBytes() : 0;
        long read = Math.addExact(total, baseBytes);
        long localMemory = Math.addExact(file.getWriterCacheBytes(), Math.multiplyExact(2L, baseBytes));
        if (grant.getSpillBytes() < file.getMaximumFileBytes()
                || grant.getNativeMemoryBytes() < localMemory
                || grant.getObjectStoreReadBytes() < read || grant.getObjectStoreWriteBytes() < total) {
            throw new IllegalArgumentException("Ordinary Dataset file exceeds its existing task resource grant");
        }
    }

    private static boolean ordinaryOperation(TaskRequest request, LanceWriteBinding lance) {
        if (lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE) {
            return lance.getExpectedReadVersion() == 0 && !lance.hasBaseSnapshot();
        }
        return lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                && lance.getExpectedReadVersion() > 0 && lance.hasBaseSnapshot()
                && lance.getBaseSnapshot().getVersion() == lance.getExpectedReadVersion()
                && lance.getBaseSnapshot().getCatalog().equals(lance.getCatalog())
                && lance.getBaseSnapshot().getDatasetUri().equals(lance.getDatasetUri())
                && lance.getBaseSnapshot().getTenantId().equals(request.getSecurity().getTenantId())
                && lance.getBaseSnapshot().getPhysicalSchemaSha256().equals(lance.getSchemaFenceSha256());
    }
}
