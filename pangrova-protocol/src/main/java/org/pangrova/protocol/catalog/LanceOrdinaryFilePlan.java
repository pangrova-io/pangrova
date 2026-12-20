package org.pangrova.protocol.catalog;

import org.pangrova.protocol.write.NativeDatasetSchemaProfiles;
import org.pangrova.protocol.write.OrdinaryDatasetVectorColumns;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OrdinaryDatasetFileIssuance;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;
import java.util.HexFormat;
import java.util.Optional;
import java.util.List;
import java.util.Locale;
import java.util.stream.IntStream;

/** Original ordinary managed Dataset allocation. No storage or task admission authority. */
public final class LanceOrdinaryFilePlan {
    private static final long MAXIMUM_FILE_BYTES = 64L * 1024 * 1024;
    private static final long MAXIMUM_TRANSACTION_BYTES = 1024 * 1024;
    public static final int MAXIMUM_FILES = 256;

    private LanceOrdinaryFilePlan() {}

    /** Both Worker admission and connector commit must use the handle's exact declared sink shape. */
    public static void requireConnectorProfile(LanceWriteBinding binding, ConnectorOutputTableHandle handle) {
        if (binding.getSchemaProfile() != NativeDatasetSchemaProfiles.encode(handle.nativeDatasetSchemaProfile())
                || binding.hasOrdinaryFile() != handle.nativeDatasetFileLimits().isPresent()
                || !binding.getOrdinaryFileVectorsList().equals(OrdinaryDatasetVectorColumns.encode(handle))) {
            throw new IllegalArgumentException("Native output binding differs from connector allocation");
        }
    }

    /** Encode the connector-owned bounds before a dispatch attempt exists. */
    public static OrdinaryDatasetFileIssuance template(NativeDatasetFileLimits limits) {
        Objects.requireNonNull(limits, "limits");
        var template = OrdinaryDatasetFileIssuance.newBuilder().setMaximumFileBytes(limits.maximumFileBytes())
                .setMaximumTransactionBytes(limits.maximumTransactionBytes())
                .setWriterCacheBytes(limits.writerCacheBytes());
        if (limits.maximumFiles() > 1) template.setMaximumFiles(limits.maximumFiles());
        return template.build();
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

    /** Reopen the same provider, object path, version, bytes and scope before private Worker selection. */
    public static void requireStableMutationParent(LanceWriteBinding binding) {
        if (!LanceOrdinaryPublication.updatesStableRows(binding.getOperation()) || !binding.hasOrdinaryFile()) {
            throw new IllegalArgumentException("Stable mutation requires an ordinary file parent");
        }
        requireBaseManifest(binding, binding.getOrdinaryFile());
    }

    private static void requireBaseManifest(LanceWriteBinding binding, OrdinaryDatasetFileIssuance file) {
        if (binding.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE) {
            if (file.hasBaseManifest() || binding.hasBaseSnapshot()) {
                throw new IllegalArgumentException("Original CREATE cannot carry an APPEND manifest");
            }
            return;
        }
        if (!existingOperation(binding)
                || !binding.hasBaseSnapshot() || !file.hasBaseManifest()) {
            throw new IllegalArgumentException("Ordinary APPEND requires its exact original accepted manifest");
        }
        var accepted = SourceSnapshotCodec.decode(binding.getBaseSnapshot(), binding.getCatalog());
        var manifest = file.getBaseManifest();
        var receipt = ObjectRevisionCodec.decode(manifest.getRevision());
        if (!manifest.getUnknownFields().asMap().isEmpty() || !manifest.hasRevision()
                || !manifest.getRelativePath().equals(accepted.manifestRelativePath())
                || !manifest.getContentSha256().equals(binding.getBaseSnapshot().getManifestSha256())
                || receipt.provider() != StorageObjectScope.requireRemoteProvider(binding.getDatasetUri())
                || receipt.sizeBytes() != accepted.manifestSize()
                || receipt.sizeBytes() > 8L * 1024 * 1024
                || !receipt.scopeSha256().equals(accepted.exactRevisionScopeSha256())
                || !("/" + receipt.objectKey()).equals(java.net.URI.create(
                        accepted.datasetUri() + "/" + accepted.manifestRelativePath()).getRawPath())) {
            throw new IllegalArgumentException("Ordinary APPEND manifest differs from its exact accepted base");
        }
    }

    /** The original fenced attempt assigns the unique file; template limits cannot be enlarged. */
    public static TaskRequest bind(TaskRequest request) {
        var write = request.getExecutionOptions().getWrite();
        var output = write.getOutputBinding();
        var lance = output.getLance();
        var file = lance.getOrdinaryFile();
        if (file.hasTaskAttempt() || !file.getDataUri().isEmpty() || file.getDataUrisCount() != 0) {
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
                issued.getDataUrisList(), new PhysicalWriteIssuance.OrdinaryTransaction(
                        lance.getDatasetUri() + "/" + lance.getTransactionStagingPrefix(),
                        issued.getMaximumTransactionBytes()));
    }

    /** Reopen only the original metadata; no provider lookup or authorization is performed. */
    public static OrdinaryDatasetFileIssuance require(TaskRequest request) {
        var lance = request.getExecutionOptions().getWrite().getOutputBinding().getLance();
        var file = lance.getOrdinaryFile();
        var template = file.toBuilder().clearTaskAttempt().clearDataUri().clearDataUris().build();
        if (!file.hasTaskAttempt() || !lance.equals(expected(request, lance, template))) {
            throw new IllegalArgumentException("Ordinary Dataset file differs from the original attempt");
        }
        return file;
    }

    private static LanceWriteBinding expected(TaskRequest request, LanceWriteBinding lance,
            OrdinaryDatasetFileIssuance template) {
        requireShape(request, lance, template);
        var prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), request.getAttempt());
        return lance.toBuilder().setTransactionStagingPrefix(prefix).setOrdinaryFile(
                boundRoster(lance, template, request.getAttempt(), rosterCount(request, template))).build();
    }

    private static void requireShape(TaskRequest request, LanceWriteBinding lance, OrdinaryDatasetFileIssuance file) {
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE || !lance.hasOrdinaryFile()
                || lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask()
                || !lance.hasCatalog() || lance.getWriteId().isBlank() || lance.getGeneration().isBlank()
                || !matchesMode(lance, request.getExecutionOptions().getWrite().getWriteMode())
                || !ordinaryOperation(request, lance)) {
            throw new IllegalArgumentException("Ordinary Dataset file requires its original connector allocation");
        }
        requireOutput(lance);
        requireBaseManifest(lance, file);
        requireLimits(file);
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
                || file.getWriterCacheBytes() <= 0 || file.getWriterCacheBytes() > file.getMaximumFileBytes()
                || file.getMaximumFiles() < 0 || maximumFiles(file) > MAXIMUM_FILES) {
            throw new IllegalArgumentException("Invalid bounded ordinary Dataset file limits");
        }
    }

    public static int maximumFiles(OrdinaryDatasetFileIssuance file) {
        return file.getMaximumFiles() == 0 ? 1 : file.getMaximumFiles();
    }

    /** Compute the complete physical roster before dispatch from the original actual resource grant. */
    private static int rosterCount(TaskRequest request, OrdinaryDatasetFileIssuance file) {
        var grant = request.getResourceGrant();
        long transaction = file.getMaximumTransactionBytes();
        long fileBytes = file.getMaximumFileBytes();
        long baseBytes = file.hasBaseManifest() ? file.getBaseManifest().getRevision().getSizeBytes() : 0;
        long overhead = Math.addExact(transaction, baseBytes);
        long localMemory = Math.addExact(file.getWriterCacheBytes(), Math.multiplyExact(2L, baseBytes));
        if (grant.getNativeMemoryBytes() < localMemory || grant.getSpillBytes() < fileBytes
                || grant.getObjectStoreReadBytes() < overhead || grant.getObjectStoreWriteBytes() < transaction) {
            throw new IllegalArgumentException("Ordinary Dataset exceeds its existing task resource grant"
                    + " (granted/required bytes: native=" + grant.getNativeMemoryBytes() + "/" + localMemory
                    + ", spill=" + grant.getSpillBytes() + "/" + fileBytes
                    + ", object read=" + grant.getObjectStoreReadBytes() + "/" + overhead
                    + ", object write=" + grant.getObjectStoreWriteBytes() + "/" + transaction + ")");
        }
        long count = Math.min(maximumFiles(file), Math.min(grant.getSpillBytes() / fileBytes,
                Math.min((grant.getObjectStoreReadBytes() - overhead) / fileBytes,
                        (grant.getObjectStoreWriteBytes() - transaction) / fileBytes)));
        if (count < 1) throw new IllegalArgumentException("Original grant cannot allocate an ordinary DATA file");
        return Math.toIntExact(count);
    }

    /** Reconstruct the immutable original list from the admitted attempt and its retained roster cardinality. */
    public static OrdinaryDatasetFileIssuance boundRoster(LanceWriteBinding lance,
            OrdinaryDatasetFileIssuance template, TaskAttemptId attempt, int count) {
        requireLimits(template);
        if (count < 1 || count > maximumFiles(template) || template.hasTaskAttempt()
                || !template.getDataUri().isEmpty() || template.getDataUrisCount() != 0) {
            throw new IllegalArgumentException("Invalid original ordinary roster");
        }
        String prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), attempt);
        String base = prefix.substring(prefix.lastIndexOf('/') + 1);
        List<String> locations = IntStream.range(0, count).mapToObj(ordinal -> {
            String suffix = ordinal == 0 ? "" : String.format(Locale.ROOT, "-%03d", ordinal);
            return StorageObjectScope.object(
                    StorageObjectScope.requireRemoteProvider(lance.getDatasetUri()).name().toLowerCase(Locale.ROOT),
                    lance.getDatasetUri(),
                    lance.getDatasetUri() + "/data/" + base + suffix + ".lance");
        }).toList();
        var bound = template.toBuilder().setTaskAttempt(attempt).setDataUri(locations.get(0));
        if (count > 1) bound.addAllDataUris(locations);
        return bound.build();
    }

    public static List<String> locations(OrdinaryDatasetFileIssuance file) {
        return file.getDataUrisCount() == 0 ? List.of(file.getDataUri()) : file.getDataUrisList();
    }

    /** The SQL write mode and the issued SDK operation must agree at every admission. */
    public static boolean matchesMode(LanceWriteBinding binding, String mode) {
        boolean create = binding.getExpectedReadVersion() == 0;
        if ("INSERT".equals(mode)) {
            return binding.getOperation() == (create ? LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                    : LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND);
        }
        if ("UPDATE".equals(mode) || "MERGE".equals(mode)) {
            return binding.getExpectedReadVersion() > 0
                    && StorageObjectScope.remoteProvider(binding.getDatasetUri()).isPresent()
                    && (!binding.getDatasetUri().startsWith("oss://") || binding.hasBaseSnapshot()
                            && binding.getDatasetUri().equals(binding.getBaseSnapshot().getDatasetUri())
                            && binding.getBaseSnapshot().getVersion() == binding.getExpectedReadVersion()
                            && binding.getBaseSnapshot().getExactRevisionScopeSha256().size() == 32)
                    && binding.getSchemaProfile() == LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_STANDARD
                    && binding.getOperation() == ("UPDATE".equals(mode)
                            ? LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE
                            : LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE);
        }
        return "OVERWRITE".equals(mode) && StorageObjectScope.remoteProvider(binding.getDatasetUri()).isPresent()
                && (!create || binding.getDatasetUri().startsWith("s3://"))
                && binding.getSchemaProfile() == LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_STANDARD
                && binding.getOperation() == (create ? LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                        : LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE);
    }

    /** A replacement must read the same exact parent as an append before encoding any file. */
    public static boolean existingOperation(LanceWriteBinding binding) {
        return binding.getExpectedReadVersion() > 0
                && (matchesMode(binding, "INSERT") || matchesMode(binding, "OVERWRITE")
                        || matchesMode(binding, "UPDATE") || matchesMode(binding, "MERGE"));
    }

    private static boolean ordinaryOperation(TaskRequest request, LanceWriteBinding lance) {
        if (lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE) {
            return lance.getExpectedReadVersion() == 0 && !lance.hasBaseSnapshot();
        }
        return existingOperation(lance) && lance.hasBaseSnapshot()
                && lance.getBaseSnapshot().getVersion() == lance.getExpectedReadVersion()
                && lance.getBaseSnapshot().getCatalog().equals(lance.getCatalog())
                && lance.getBaseSnapshot().getDatasetUri().equals(lance.getDatasetUri())
                && lance.getBaseSnapshot().getTenantId().equals(request.getSecurity().getTenantId())
                && lance.getBaseSnapshot().getPhysicalSchemaSha256().equals(lance.getSchemaFenceSha256());
    }
}
