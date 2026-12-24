package org.pangrova.protocol.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.IcebergEqualityReadContract;
import org.pangrova.protocol.source.enums.ExactSourceLocatorKind;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.resource.StageResourceGrants;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import java.util.HashSet;
import java.util.List;

import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ResourceUsage;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.ExecutionCallbackContext;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.ShufflePartitionPublication;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

/** Canonical v2 task construction and Worker-admission validation. */
public final class CanonicalTaskRequests {
    public static final int MAX_BUILD_KEY_COLUMNS = 4;
    public static final int MAX_EXTERNAL_PARTITIONS_PER_INPUT = 32;

    public static final int MAX_COVERAGE_IDENTITIES = 4_096;
    private static final int SHA256_BYTES = 32;
    private static final int MAX_PORT = 65_535;

    private CanonicalTaskRequests() {}

    /** Private whole-source selections rely on the independently qualified original Worker.
     * Generic task cloning must not substitute another process without the original stage planner. */
    public static boolean requiresOriginalWorkerPlacement(TaskRequest task) {
        return GeneratedInputWitnessReadContract.directLeaf(task).isPresent()
                || task.getSplitsList().stream().anyMatch(ExternalLanceReadQualification::isCandidate)
                || task.getSplitsList().stream().anyMatch(split -> split.hasExternalPaimonRead())
                || IcebergEqualityReadContract.containsCandidate(task)
                || PaimonOssLogicalReadContract.containsCandidate(task)
                || task.getSplitsList().stream().anyMatch(ExactSourceReadContract::isManagedOssParquetRead)
                || task.getSplitsList().stream().anyMatch(split -> split.hasFileDetail()
                && (split.getFileDetail().hasLanceScalarIndex() || split.getFileDetail().hasLanceOfficialIndex()
                        || split.getFileDetail().hasLanceRealtimeHistory()));
    }

    /** Validates Native adapter observations in the signed accounting domain. */
    public static boolean nativeObjectReadsWithinUsage(org.pangrova.protocol.v2.TaskReport status) {
        if (!status.hasNativeObjectReads()) return true;
        var reads = status.getNativeObjectReads();
        if (!status.hasUsage() || !reads.getUnknownFields().asMap().isEmpty()
                || reads.getRequestedBytes() < 0 || reads.getReturnedBytes() < 0
                || reads.getPayloadCalls() < 0 || reads.getMetadataCalls() < 0 || reads.getFailedCalls() < 0
                || reads.getS3SdkAttempts() < 0 || reads.getS3SdkRetries() < 0
                || reads.getS3ResponseBodyBytes() < 0) {
            return false;
        }
        long metadataFailures = Math.max(0L, reads.getFailedCalls() - reads.getPayloadCalls());
        return reads.getRequestedBytes() <= status.getUsage().getObjectStoreReadBytes()
                && reads.getReturnedBytes() <= reads.getRequestedBytes()
                && (reads.getReturnedBytes() == 0 || reads.getPayloadCalls() > 0)
                && metadataFailures <= reads.getMetadataCalls()
                && reads.getS3SdkRetries() <= reads.getS3SdkAttempts()
                && (reads.getS3ResponseBodyBytes() == 0 || reads.getS3SdkAttempts() > 0);
    }

    /** Accepts Flight observations from the exact successfully delivered Native OUTPUT report. */
    public static boolean nativeResultDeliveryMatchesOutput(TaskRequest request, TaskReport status) {
        if (!status.hasNativeResultDelivery()) return true;
        var delivery = status.getNativeResultDelivery();
        return request != null && request.getExecutionOptions().getDirectResultOutput()
                && status.getState() == TaskState.TASK_STATE_FINISHED
                && status.getReportOrigin() == TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                && delivery.getUnknownFields().asMap().isEmpty()
                && delivery.getPayloadBatches() >= 0
                && delivery.hasFirstPayloadNanos() == (delivery.getPayloadBatches() > 0)
                && delivery.getFirstPayloadNanos() >= 0
                && delivery.getFirstPayloadNanos() <= delivery.getProducerEofNanos()
                && delivery.getProducerEofNanos() <= delivery.getTransportCompleteNanos();
    }

    /** Validates canonical usage against its exact grant in Java's representable accounting domain. */
    public static boolean usageWithinGrant(ResourceUsage usage, StageResourceGrant grant) {
        return usage.getCpuNanos() >= 0 && memoryWithinGrant(usage, grant) && exchangeWithinGrant(usage, grant)
                && invocationWithinGrant(usage, grant);
    }

    private static boolean memoryWithinGrant(ResourceUsage usage, StageResourceGrant grant) {
        return withinBudget(usage.getPeakNativeMemoryBytes(), grant.getNativeMemoryBytes())
                && withinBudget(usage.getPeakJvmHeapBytes(), grant.getJvmHeapBytes())
                && withinBudget(usage.getSpillBytes(), grant.getSpillBytes())
                && withinBudget(usage.getCandidateRows(), grant.getCandidateRows())
                && withinBudget(usage.getCandidateBytes(), grant.getCandidateBytes());
    }

    private static boolean exchangeWithinGrant(ResourceUsage usage, StageResourceGrant grant) {
        return withinBudget(usage.getShuffleSendBytes(), grant.getShuffleSendBytes())
                && withinBudget(usage.getShuffleReceiveBytes(), grant.getShuffleReceiveBytes())
                && withinBudget(usage.getObjectStoreReadBytes(), grant.getObjectStoreReadBytes())
                && withinBudget(usage.getObjectStoreWriteBytes(), grant.getObjectStoreWriteBytes());
    }

    private static boolean invocationWithinGrant(ResourceUsage usage, StageResourceGrant grant) {
        return withinBudget(usage.getProviderItems(), grant.getProviderItems())
                && withinBudget(usage.getProviderAttempts(), grant.getProviderAttempts())
                && withinBudget(usage.getProviderRequestBytes(), grant.getProviderRequestBytes())
                && withinBudget(usage.getProviderResponseBytes(), grant.getProviderResponseBytes())
                && usage.getObservedProviderResponseBytes() >= usage.getProviderResponseBytes()
                && withinBudget(usage.getMediaBytes(), grant.getMediaBytes());
    }

    private static boolean withinBudget(long value, long limit) {
        return value >= 0 && limit >= 0 && value <= limit;
    }

    /** Validates the same admitted task authority used by every Native callback. */
    public static ExecutionCallbackContext callbackFor(TaskRequest request) {
        validateForAdmission(request);

        var callback = ExecutionCallbackContext.newBuilder()
                .setProtocol(request.getProtocol()).setSecurity(request.getSecurity())
                .setAttempt(request.getAttempt()).setResourceGrant(request.getResourceGrant())
                .setDeadlineEpochMs(request.getDeadlineEpochMs());
        if (request.hasTraceContext()) {
            callback.setTraceContext(request.getTraceContext());
        }
        return callback.build();
    }

    /** Validates the authority received across the Native execution boundary. */
    public static void validateCallback(ExecutionCallbackContext context) {
        if (context == null || !context.getUnknownFields().asMap().isEmpty()
                || !context.hasProtocol() || !context.hasAttempt() || !context.hasSecurity()
                || !context.hasResourceGrant()) {
            throw new IllegalArgumentException("Callback task authority is absent or contains unknown fields");
        }
        CanonicalProtocolIdentity.validate(context.getProtocol());
        validateAttempt(context.getAttempt());
        requireSecurityContext(context.getSecurity());
        requireDeadline(context.getDeadlineEpochMs());
        StageResourceGrants.validate(context.getResourceGrant());
        requireKnownTraceContext(context.getTraceContext());
    }

    private static void requireKnownTraceContext(org.pangrova.protocol.v2.TraceContext trace) {
        if (!trace.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Callback trace context contains unknown fields");
        }
    }

    /** Validates preparation authority independently of relational task execution. */
    public static void validateSourcePreparation(org.pangrova.protocol.v2.SourcePreparationRequest request) {
        if (request == null || !request.getUnknownFields().asMap().isEmpty()
                || !request.hasProtocol() || !request.hasAttempt() || !request.hasSecurity()
                || !request.hasResourceGrant() || !request.hasSourceCommandSha256()) {
            throw new IllegalArgumentException("Source preparation authority is incomplete");
        }
        CanonicalProtocolIdentity.validate(request.getProtocol());
        validateAttempt(request.getAttempt());
        requireSecurityContext(request.getSecurity());
        StageResourceGrants.validateSourcePreparation(request.getResourceGrant());
        requireDeadline(request.getDeadlineEpochMs());
        if (!request.getTraceContext().getUnknownFields().asMap().isEmpty()
                || !request.getSourceCommandSha256().getUnknownFields().asMap().isEmpty()
                || request.getSourceCommandSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || request.getSourceCommandSha256().getDigest().size() != SHA256_BYTES) {
            throw new IllegalArgumentException("Source preparation trace or command digest is invalid");
        }
    }

    /**
     * Validates all identity and integrity fields required before Worker
     * admission. Native independently validates the same canonical request.
     */
    public static void validateForAdmission(TaskRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("TaskRequest must not be null");
        }
        if (request.getWorkerLocalStorageBindingsCount() != 0 || request.hasWorkerLocalCopyInput()
                || request.hasWorkerLocalRetainedFile() || request.hasWorkerLocalGeneratedInputWitnessRead()) {
            throw new IllegalArgumentException("Network tasks must not contain Worker-local storage bindings");
        }
        CanonicalProtocolIdentity.validate(request.getProtocol());
        validateAttempt(request.getAttempt());
        requireTaskKind(request);
        if (request.getExecutionOptions().getWrite().getOutputBinding().getLance()
                .getOriginalInputAllocation().hasRetainedFile()) {
            if (request.hasCopySourceStagingCommandSha256() || request.hasCdcIngest()
                    || request.hasCompactionStage()) {
                throw new IllegalArgumentException("Retained FILE requires its own original task");
            }
            OriginalArrowInputTaskPlan.require(request);
        }
        validateHistorySourceManifest(request);
        if (request.hasLanceOssTensorSnapshot()) {
            LanceOssSelectedPartitionContract.requireTensorStage(request);
        }
        org.pangrova.protocol.substrait.TemporalResourceAdmission.requireTask(request);
        validateCopySourceStagingCommand(request);
        requireSecurityContext(request.getSecurity());
        if (request.getSplitsList().stream().anyMatch(ExternalLanceReadQualification::isCandidate)) {
            ExternalLanceReadQualification.requireShape(request);
        } else if (request.getSplitsList().stream().anyMatch(split -> split.hasExternalPaimonRead())) {
            ExternalPaimonReadQualification.requireShape(request);
        } else if (request.getSplitsList().stream().anyMatch(split -> split.hasExternalIcebergRead())) {
            // Only the exact external task envelope can enter the dedicated registered Worker route.
            // General storage readers and retained exports still reject this registration.
            PaimonAcceptedSnapshotReadContract.requireTask(request);
            IcebergMixedReadQualification.requireExternalAdmissionShape(request);
        } else {
            requireTaskReadersSupported(request);
        }
        requireKnownTraceContext(request.getTraceContext());
        boolean compact = request.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_COMPACT_STAGE;
        if (!compact && request.getResourceGrant().hasCompactionNativeSort()) {
            throw new IllegalArgumentException("A Native sort reservation requires its original COMPACT stage");
        }
        if (compact) {
            org.pangrova.protocol.maintenance.CompactionStageCodec.decodeTask(request);
        } else {
            if (request.hasCompactionStage()) {
                throw new IllegalArgumentException("Compaction stage binding requires its own task kind");
            }
            if (request.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST) {
                validateCdcIngest(request);
            } else {
                requireValidPlanChecksum(request);
            }
        }
        requireDeadline(request.getDeadlineEpochMs());
        if (compact) {
            StageResourceGrants.validateSourcePreparation(request.getResourceGrant());
        } else {
            StageResourceGrants.validate(request.getResourceGrant());
        }
        validateSerializedOutputGrant(request);
        validateShuffleExecution(request);
        validateUniqueBindings(request);
        validateCoverageIdentityBounds(request);
        validateExchangeInputs(request);
        validateRuntimeFilters(request);
        validateBuildKeyOrdinals(request);
    }

    private static void validateHistorySourceManifest(TaskRequest request) {
        boolean history = request.getSplitsList().stream().anyMatch(split -> split.hasFileDetail()
                && split.getFileDetail().hasLanceRealtimeHistory());
        if (history) {
            if (request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ
                    || request.getSplitsCount() != 1
                    || request.getSourceManifestSha256().size() != SHA256_BYTES) {
                throw new IllegalArgumentException("Retained event READ requires its immutable source manifest");
            }
        } else if (!request.getSourceManifestSha256().isEmpty()) {
            throw new IllegalArgumentException("Ordinary tasks do not carry a realtime history source manifest");
        }
    }

    private static void validateBuildKeyOrdinals(TaskRequest request) {
        var ordinals = request.getBuildKeyOrdinalsList();
        if (ordinals.isEmpty()) return;
        if (ordinals.size() > MAX_BUILD_KEY_COLUMNS
                || request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ
                || !request.getExecutionOptions().hasShuffle()
                || request.getExecutionOptions().getDirectResultOutput()
                || request.getExchangeInputsCount() != 0) {
            throw new IllegalArgumentException("Runtime-filter build keys require a bounded leaf shuffle producer");
        }
        int previous = -1;
        for (int ordinal : ordinals) {
            if (ordinal <= previous) {
                throw new IllegalArgumentException("Runtime-filter build key ordinals must be sorted and distinct");
            }
            previous = ordinal;
        }
    }

    private static void validateSerializedOutputGrant(TaskRequest request) {
        var options = request.getExecutionOptions();
        if ((options.getDirectResultOutput() || options.hasShuffle())
                && request.getResourceGrant().getShuffleBufferBytes() <= 0) {
            throw new IllegalArgumentException("Serialized output requires a positive serialized-buffer grant");
        }
    }

    /** Validates the declared coverage identity bounds of the original request. */
    public static void validateCoverageIdentityBounds(TaskRequest request) {
        HashSet<SourceKey> sources = new HashSet<>();
        SourceKey previous = null;
        for (var split : request.getSplitsList()) {
            String source = split.getSourceId();
            String snapshot = split.getSourceSnapshot();
            if (previous != null && previous.id().equals(source) && previous.snapshot().equals(snapshot)) {
                continue;
            }
            previous = new SourceKey(source, snapshot);
            sources.add(previous);
            if (sources.size() > MAX_COVERAGE_IDENTITIES) {
                throw new IllegalArgumentException(
                        "TaskRequest has too many source snapshot coverage identities");
            }
        }
        long artifacts = 0;
        for (var binding : request.getOperatorBindingsList()) {
            artifacts += binding.getArtifactsCount();
            if (artifacts > MAX_COVERAGE_IDENTITIES) {
                throw new IllegalArgumentException(
                        "TaskRequest has too many artifact coverage identities");
            }
        }
    }

    private record SourceKey(String id, String snapshot) {}

    private static void requireTaskKind(TaskRequest request) {
        if (request.getTaskKindValue() == 0) {
            throw new IllegalArgumentException("TaskRequest task_kind is required");
        }
    }

    private static void validateCopySourceStagingCommand(TaskRequest request) {
        boolean copySplit = request.getSplitsList().stream()
                .anyMatch(split -> "copy".equals(split.getConnectorId()));
        if (!request.hasCopySourceStagingCommandSha256()) {
            if (copySplit) throw new IllegalArgumentException("COPY source split requires its private staging command");
            return;
        }
        // The staging RPC has no splits; executing inputs are one exact COPY object.
        if (request.getSplitsCount() != 0 && (request.getSplitsCount() != 1 || !copySplit)) {
            throw new IllegalArgumentException("COPY source command requires one COPY connector split");
        }
        var checksum = request.getCopySourceStagingCommandSha256();
        boolean sourceOrWrite = request.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ
                || request.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE;
        if (!sourceOrWrite
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != SHA256_BYTES
                || !checksum.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException(
                    "COPY staging command requires a source-read or write task and SHA-256 digest");
        }
    }

    private static void requireSecurityContext(SecurityContext security) {
        if (security.getTenantId().isBlank() || security.getPrincipal().isBlank()
                || !security.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException(
                    "TaskRequest tenant and principal are required");
        }
    }

    private static void validateCdcIngest(TaskRequest request) {
        if (!request.hasCdcIngest()) {
            throw new IllegalArgumentException("CDC ingest task requires its exact bounded source binding");
        }
        if (!request.getSubstraitPlan().isEmpty() || request.getSplitsCount() != 0
                || request.getOperatorBindingsCount() != 0 || request.getExchangeInputsCount() != 0
                || request.getInitialRuntimeFiltersCount() != 0) {
            throw new IllegalArgumentException(
                    "CDC ingest task cannot carry a plan, splits, operators, exchanges or runtime filters");
        }
        var cdc = request.getCdcIngest();
        if (cdc.getStreamId().isBlank() || cdc.getTenantId().isBlank()
                || cdc.getSourceOwnershipEpoch().isBlank() || cdc.getSourceProvider().isBlank()
                || cdc.getSourceIncarnation().isBlank()
                || cdc.getFormatId().isBlank() || cdc.getTargetTableUuid().isBlank()
                || cdc.getCommitIntentId().isBlank() || cdc.getBaseSnapshotId() < -1) {
            throw new IllegalArgumentException("CDC ingest task is missing its durable source/write identity");
        }
        if (!cdc.getTenantId().equals(request.getSecurity().getTenantId())) {
            throw new IllegalArgumentException("CDC ingest tenant differs from the task security tenant");
        }
        var operations = cdc.getAllowedOperationsList();
        if (operations.isEmpty() || operations.stream().distinct().count() != operations.size()
                || operations.contains(CdcWriteOperation.CDC_WRITE_OPERATION_UNSPECIFIED)
                || operations.contains(CdcWriteOperation.UNRECOGNIZED)) {
            throw new IllegalArgumentException("CDC ingest task requires explicit, unique authorized operations");
        }
        if (cdc.getRangesCount() == 0) {
            throw new IllegalArgumentException("CDC ingest task requires at least one bounded source range");
        }
        for (var range : cdc.getRangesList()) {
            if (range.getTopic().isBlank() || range.getPartition() < 0
                    || range.getStartOffset() < 0 || range.getEndOffset() <= range.getStartOffset()) {
                throw new IllegalArgumentException("CDC ingest range is not a bounded topic partition interval");
            }
        }
        if (!cdc.hasWrite()) {
            throw new IllegalArgumentException("CDC ingest task requires its exact connector write binding");
        }
        if (cdc.hasRealtimeOutput()) {
            org.pangrova.protocol.source.RealtimeEventOutputCodec.requireTask(request);
        }
        var checksum = cdc.getCommitIdentitySha256();
        if (cdc.getCommitIdentitySha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != SHA256_BYTES
                || !checksum.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("CDC ingest commit identity must be canonical SHA-256");
        }
    }

    private static void requireValidPlanChecksum(TaskRequest request) {
        if (request.getSubstraitPlan().isEmpty()
                || !request.hasSubstraitPlanChecksum()
                || request.getSubstraitPlanChecksum().getAlgorithm()
                        != Checksum.Algorithm.ALGORITHM_SHA256
                || !hasMatchingPlanDigest(request)) {
            throw new IllegalArgumentException(
                    "TaskRequest Substrait plan checksum is invalid");
        }
    }

    private static boolean hasMatchingPlanDigest(TaskRequest request) {
        return ProtocolChecksums.sha256(request.getSubstraitPlan()).getDigest()
                .equals(request.getSubstraitPlanChecksum().getDigest());
    }

    private static void requireDeadline(long deadlineEpochMs) {
        if (deadlineEpochMs <= 0) {
            throw new IllegalArgumentException("TaskRequest deadline is required");
        }
    }

    private static void validateShuffleExecution(TaskRequest request) {
        if (!request.hasExecutionOptions()
                || !request.getExecutionOptions().hasShuffle()) {
            return;
        }
        var shuffle = request.getExecutionOptions().getShuffle();
        validateShuffleOptions(shuffle);
        boolean remote = shuffle.getPersistenceMode()
                == org.pangrova.protocol.v2.ShufflePersistenceMode
                        .SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE;
        if (remote != shuffle.hasExecutionBinding()) {
            throw invalidShuffleBinding();
        }
        if (remote) {
            validateRemoteShuffleBinding(request, shuffle.getExecutionBinding());
        }
    }

    private static void validateShuffleOptions(
            org.pangrova.protocol.v2.ShuffleTaskOptions shuffle) {
        if (shuffle.getSerde() != org.pangrova.protocol.v2.BatchSerde.BATCH_SERDE_ARROW_BATCH
                || shuffle.getPartitionCount() == 0
                || !List.of("none", "lz4", "zstd").contains(shuffle.getCompressionCodec())
                || shuffle.getBatchSize() <= 0
                || shuffle.getPersistenceModeValue() == 0) {
            throw invalidShuffleBinding();
        }
    }

    private static void validateRemoteShuffleBinding(
            TaskRequest request,
            org.pangrova.protocol.v2.ShuffleExecutionBinding binding) {
        if (binding.getShuffleId().isBlank()
                || binding.getEndpointsCount() == 0
                || binding.getPlanEpoch() != request.getAttempt().getPlanEpoch()
                || !binding.hasExecutionOwner()
                || !binding.getExecutionOwner().equals(
                        request.getAttempt().getExecutionOwner())
                || binding.getEndpointsList().stream().anyMatch(endpoint ->
                        endpoint.getHost().isBlank() || endpoint.getPort() <= 0)) {
            throw invalidShuffleBinding();
        }
    }

    private static IllegalArgumentException invalidShuffleBinding() {
        return new IllegalArgumentException(
                "TaskRequest shuffle execution binding is incomplete or inconsistent");
    }

    /** Validates the original task attempt identity before use. */
    public static void validateAttempt(TaskAttemptId attempt) {
        if (attempt.getQueryOrJobId().isBlank()
                || attempt.getTaskId().isBlank()
                || attempt.getPlanEpoch() <= 0
                || attempt.getFencingToken() <= 0
                || attempt.getControlEpoch() <= 0
                || attempt.getStageId() < 0 || attempt.getPartitionId() < 0 || attempt.getAttemptId() < 0
                || !attempt.getUnknownFields().asMap().isEmpty()) {
            throw incompleteAttempt();
        }
        validateExecutionOwner(attempt);
        if (attempt.hasWorkerExecutionIdentity()) {
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(attempt.getWorkerExecutionIdentity());
        }
    }

    private static void validateExecutionOwner(
            org.pangrova.protocol.v2.TaskAttemptId attempt) {
        if (!attempt.hasExecutionOwner()
                || attempt.getExecutionOwner().getOwnerId().isBlank()
                || attempt.getExecutionOwner().getOwnerIncarnation().isBlank()
                || attempt.getExecutionOwner().getFencingToken() <= 0
                || !attempt.getExecutionOwner().getUnknownFields().asMap().isEmpty()) {
            throw incompleteAttempt();
        }
    }

    private static IllegalArgumentException incompleteAttempt() {
        return new IllegalArgumentException(
                "TaskRequest attempt and execution-owner identity are incomplete");
    }

    private static void validateUniqueBindings(TaskRequest request) {
        HashSet<String> planNodeIds = new HashSet<>();
        for (OperatorBinding binding : request.getOperatorBindingsList()) {
            org.pangrova.protocol.type.TabularVectorSchemaContract.requireSinkRole(binding);
            if (binding.getPlanNodeId().isBlank()
                    || !planNodeIds.add(binding.getPlanNodeId())) {
                throw new IllegalArgumentException(
                        "TaskRequest operator binding identity is blank or duplicated");
            }
        }
    }

    private static void validateExchangeInputs(TaskRequest request) {
        HashSet<String> inputIds = new HashSet<>();
        for (var input : request.getExchangeInputsList()) {
            String inputId = input.getPlanNodeId() + '\u0000' + input.getExchangeId();
            if (!isValidExchangeInput(input, inputId, inputIds)) {
                throw new IllegalArgumentException(
                        "TaskRequest exchange input is incomplete or duplicated");
            }
            if (input.hasDirect()) {
                HashSet<String> producers = new HashSet<>();
                for (var source : input.getDirect().getSourcesList()) {
                    String producer = source.getSourceStageId() + ":"
                            + source.getSourcePartitionId();
                    if (!isValidExchangeSource(source, producer, producers)) {
                        throw new IllegalArgumentException(
                                "TaskRequest exchange source is incomplete or duplicated");
                    }
                }
            } else if (!validExternalInput(input.getExternal())
                    || !input.getExternal().getExecutionOwner().equals(request.getAttempt().getExecutionOwner())
                    || input.getExternal().getDeadlineEpochMs() != request.getDeadlineEpochMs()) {
                throw new IllegalArgumentException(
                        "TaskRequest external shuffle input is incomplete");
            }
        }
    }

    private static boolean isValidExchangeInput(
            org.pangrova.protocol.v2.ExchangeInputBinding input,
            String inputId,
            HashSet<String> inputIds) {
        return !input.getPlanNodeId().isBlank()
                && !input.getExchangeId().isBlank()
                && inputIds.add(inputId)
                && input.getNoMoreSources()
                && input.getExpectedSourcePartitions() != 0
                && input.getTransportCase()
                        != org.pangrova.protocol.v2.ExchangeInputBinding
                                .TransportCase.TRANSPORT_NOT_SET
                && validTransportCardinality(input)
                && input.getReadModeValue() != 0;
    }

    private static boolean validTransportCardinality(
            org.pangrova.protocol.v2.ExchangeInputBinding input) {
        return input.hasDirect()
                ? input.getDirect().getSourcesCount()
                        == input.getExpectedSourcePartitions()
                : input.getExpectedSourcePartitions() == 1;
    }

    /** Checks the complete external input wire envelope including its exact endpoint coverage and publication. */
    public static boolean validExternalInput(
            org.pangrova.protocol.v2.ExternalShuffleInput external) {
        return validExternalIdentity(external)
                && validPublications(external.getPublicationsList())
                && external.getExpectedProducerPartitions() > 0
                && external.getExpectedProducerSetChecksum().getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256
                && external.getExpectedProducerSetChecksum().getDigest().size() == SHA256_BYTES
                && validExternalReadCapability(external)
                && validExternalAddress(external)
                && exactPartitionCoverage(
                        external.getEndpointsList(), external.getPartitionCount());
    }

    private static boolean validPublications(java.util.List<ShufflePartitionPublication> publications) {
        long batches = 0;
        for (var publication : publications) {
            if (!validPartitionPublication(publication)) {
                return false;
            }
            long count = publication.getLastSequence() - publication.getStartSequence() + 1;
            if (count > Long.MAX_VALUE - batches) return false;
            batches += count;
        }
        return true;
    }

    /** Checks coordinator-attested partition bounds before a Worker opens any external read. */
    public static boolean validPartitionPublication(ShufflePartitionPublication evidence) {
        long first = evidence.getStartSequence();
        long last = evidence.getLastSequence();
        return evidence.hasLastSequence() && last >= -1 && last < Long.MAX_VALUE && first >= 0
                && evidence.hasTotalBytes() && evidence.getTotalBytes() >= 0
                && evidence.hasTotalRows() && evidence.getTotalRows() >= 0
                && evidence.getManifestSha256().size() == SHA256_BYTES
                && (last == -1
                        ? !evidence.hasStartSequence() && evidence.getTotalBytes() == 0 && evidence.getTotalRows() == 0
                        : first <= last && last - first < Math.min(evidence.getTotalBytes(), evidence.getTotalRows()));
    }

    private static boolean validExternalIdentity(
            org.pangrova.protocol.v2.ExternalShuffleInput external) {
        var owner = external.getExecutionOwner();
        return !external.getShuffleId().isBlank()
                && external.hasSourcePartitionStart()
                && external.getSourcePartitionStart() >= 0
                && external.getPartitionCount() > 0
                && external.getPublicationsCount() >= 1
                && external.getPublicationsCount() <= MAX_EXTERNAL_PARTITIONS_PER_INPUT
                && external.getPublicationsCount() <= external.getPartitionCount() - external.getSourcePartitionStart()
                && external.getPlanEpoch() > 0
                && external.hasExecutionOwner()
                && !owner.getOwnerId().isBlank()
                && !owner.getOwnerIncarnation().isBlank()
                && owner.getFencingToken() > 0
                && external.getDeadlineEpochMs() > 0;
    }

    private static boolean validExternalReadCapability(
            org.pangrova.protocol.v2.ExternalShuffleInput external) {
        return external.hasReadCapability()
                && !external.getReadCapability().getToken().isEmpty()
                && external.getReadCapability().getExpiresAtEpochMs() >= external.getDeadlineEpochMs();
    }

    private static boolean validExternalAddress(
            org.pangrova.protocol.v2.ExternalShuffleInput external) {
        return external.hasCommitAddress()
                && !external.getCommitAddress().getHost().isBlank()
                && validPort(external.getCommitAddress().getPort());
    }

    private static boolean exactPartitionCoverage(
            java.util.List<org.pangrova.protocol.v2.ShuffleServiceEndpoint> endpoints,
            int partitionCount) {
        int cursor = 0;
        for (var endpoint : endpoints) {
            if (endpoint.getHost().isBlank() || !validPort(endpoint.getPort())
                    || endpoint.getPartitionStart() != cursor
                    || endpoint.getPartitionEnd() <= cursor
                    || endpoint.getPartitionEnd() > partitionCount) {
                return false;
            }
            cursor = endpoint.getPartitionEnd();
        }
        return cursor == partitionCount;
    }

    private static boolean validPort(int port) {
        return port > 0 && port <= MAX_PORT;
    }

    private static boolean isValidExchangeSource(
            org.pangrova.protocol.v2.ExchangePartitionSource source,
            String producer,
            HashSet<String> producers) {
        return !source.getSourceTaskId().isBlank()
                && producers.add(producer)
                && source.getSourceStageId() >= 0
                && source.getSourcePartitionId() >= 0
                && source.getOutputPartitionId() >= 0
                && source.getAttemptId() >= 0
                && source.getPlanEpoch() > 0
                && source.getFencingToken() > 0
                && !source.getHost().isBlank()
                && validPort(source.getPort())
                && !source.getSignedTicket().isEmpty()
                && source.getTicketExpiresAtEpochMs() > 0
                && source.getExpectedRows() >= 0
                && source.getExpectedBytes() >= 0;
    }

    private static void validateRuntimeFilters(TaskRequest request) {
        HashSet<String> planNodeIds = new HashSet<>();
        for (var binding : request.getInitialRuntimeFiltersList()) {
            if (!TaskRuntimeFilterWire.hasScanTarget(binding)
                    || (binding.getSoleTableScan() && request.getInitialRuntimeFiltersCount() != 1)
                    || !planNodeIds.add(binding.getPlanNodeId())
                    || binding.getFiltersCount() == 0
                    || binding.getFiltersList().stream().anyMatch(filter ->
                            filter.getColumnName().isBlank()
                                    || filter.getScopeValue() == 0
                                    || filter.getPredicateCase()
                                            == org.pangrova.protocol.v2.RuntimeFilter
                                                    .PredicateCase.PREDICATE_NOT_SET)) {
                throw new IllegalArgumentException(
                        "TaskRequest initial runtime-filter binding is invalid");
            }
        }
    }

    /** Structural only; the installed signed provider-pair Worker remains the execution authority. */
    public static void requireTypedManagedOssExport(TaskRequest request) {
        if (request.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_EXPORT || request.getSplitsCount() == 0
                || request.getOperatorBindingsCount() == 0 || request.getExchangeInputsCount() != 0
                || request.getExecutionOptions().hasWrite() || request.getExecutionOptions().getDirectResultOutput()
                || request.hasWorkerLocalCopyInput() || request.hasCopySourceStagingCommandSha256()
                || request.hasWorkerLocalRetainedFile() || !request.getSourceManifestSha256().isEmpty()
                || request.hasCdcIngest() || request.hasCompactionStage()
                || request.getSecurity().getTenantId().isBlank() || request.getSecurity().getPrincipal().isBlank()
                || request.getResourceGrant().getObjectStoreWriteBytes() <= 0) {
            throw new IllegalArgumentException("Managed Iceberg OSS typed export requires its original ordered task");
        }
        var sinks = request.getOperatorBindingsList().stream().filter(OperatorBinding::hasOutputArtifact).toList();
        if (sinks.size() != 1) throw new IllegalArgumentException("Typed OSS source requires one original sink");
        var binding = sinks.get(0);
        var output = binding.getOutputArtifact();
        var nodes = new java.util.HashSet<String>();
        nodes.add(binding.getPlanNodeId());
        for (var overlay : request.getOperatorBindingsList()) {
            if (overlay.equals(binding)) continue;
            if (!nodes.add(overlay.getPlanNodeId()) || overlay.hasModel() || overlay.hasOutputArtifact()
                    || overlay.getArtifactsCount() != 1 || overlay.getResources().getObjectStoreWriteBytes() != 0
                    || !overlay.getCapability().equals(
                            org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                                    .generatedValuesBackgroundOverlayPlanRef())) {
                throw new IllegalArgumentException("Typed OSS source requires its original local generated overlay");
            }
            var input = overlay.getArtifacts(0);
            if (!input.getArtifactType().equals("GENERATED_COLUMN_VALUES") || input.hasOriginalGeneratedValuesStorage()
                    || input.hasOriginalIndexStorage() || !input.getFormat().equals(
                            org.pangrova.protocol.capability.BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                    || !input.getRowLocator().equals(
                            org.pangrova.protocol.capability.BuiltInCapabilityCatalog.physicalRowLocatorContract())
                    || !input.getSourceId().equals(request.getSplits(0).getSourceId())
                    || !input.getSourceSnapshot().equals(request.getSplits(0).getSourceSnapshot())) {
                throw new IllegalArgumentException("Typed OSS source requires its exact original local v3 publication");
            }
        }
        var authority = output.getStorageAuthority();
        var first = request.getSplits(0);
        if (!binding.getCapability().equals(
                    org.pangrova.protocol.capability.BuiltInCapabilityCatalog.tabularExportTypedVectorPlanRef())
                || !output.getArtifactType().equals("TABULAR_EXPORT")
                || output.getTabularOutputLogicalTypesCount() == 0
                || !output.hasStorageAuthority() || !authority.getRequireS3Version()
                || authority.getExactRevisionScopeSha256().size() != 32
                || authority.getCatalog().getCatalogName().equals(first.getCatalog().getCatalogName())
                || request.getSplitsList().stream().anyMatch(split -> !split.hasIcebergExactTableRoot()
                        || split.hasExternalIcebergRead() || split.getFileDetail().getIndexEvalHintsCount() != 0
                        || !split.getFileDetail().getIceberg().getDeleteFilesList().isEmpty())) {
            throw new IllegalArgumentException(
                    "Typed OSS physical source requires one exact Iceberg input and S3 target");
        }
        org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.validate(authority);
        ExactSourceReadContract.requireManagedOssReadCohort(request.getSplitsList());
        var projection = NativeDatasetReadPlanCodec.retainedExportProjection(request);
        NativeDatasetReadPlanCodec.requireRetainedReadBudget(request, projection);
    }

    /** The full original task contract is required for retained export stages, never the task kind alone. */
    public static void requireTaskReadersSupported(TaskRequest request) {
        PaimonAcceptedSnapshotReadContract.requireTask(request);
        if (request.getSplitsList().stream().anyMatch(NativeLanceExtentPartitionCodec::isCandidate)) {
            NativeLanceExtentPartitionCodec.requireTask(request);
            return;
        }
        if (request.getSplitsList().stream().anyMatch(ExactSourceReadContract::isManagedOssParquetRead)) {
            if (request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_BUILD) {
                IcebergOssGeneratedSourceQualification.requireTask(request);
                return;
            }
            if (request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT) {
                requireTypedManagedOssExport(request);
                return;
            }
            if (request.getTaskKind() != TaskKind.TASK_KIND_READ || request.getExecutionOptions().hasWrite()
                    || request.hasWorkerLocalCopyInput() || request.hasCopySourceStagingCommandSha256()
                    || request.hasWorkerLocalRetainedFile() || !request.getSourceManifestSha256().isEmpty()
                    || request.hasCdcIngest() || request.hasCompactionStage() || request.getOperatorBindingsCount() != 0
                    || request.getSecurity().getTenantId().isBlank() || request.getSecurity().getPrincipal().isBlank()
                    || request.getResourceGrant().getNativeMemoryBytes() <= 0
                    || request.getResourceGrant().getObjectStoreReadBytes() <= 0) {
                throw new IllegalArgumentException("Managed OSS Parquet requires an admitted bounded READ");
            }
            ExactSourceReadContract.requireManagedOssReadCohort(request.getSplitsList());
            return;
        }
        if (request.getSplitsList().stream().anyMatch(
                org.pangrova.protocol.source.IcebergMixedReadContract::hasPositions)) {
            IcebergMixedReadQualification.requireAdmissionShape(request);
            return;
        }
        if (IcebergEqualityReadContract.containsCandidate(request)) {
            IcebergEqualityReadContract.requireTask(request);
            return;
        }
        if (PaimonOssLogicalReadContract.containsCandidate(request)) {
            // Only canonical shape is checked at the network boundary. The selected Worker
            // independently verifies its installed release before lending any local credential.
            PaimonOssLogicalReadContract.requireTask(request);
            return;
        }
        boolean retained = (request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                || request.getTaskKind() == TaskKind.TASK_KIND_SHUFFLE_WRITE)
                && request.getSplitsList().stream().anyMatch(split ->
                        ExactSourceReadContract.requiresExactFileReader(split)
                                || ExactSourceReadContract.requiresRetainedPartitionReader(split));
        if (!retained) {
            request.getSplitsList().forEach(split ->
                    ExactSourceReadContract.requireTaskReaderSupported(split, request.getTaskKind()));
            return;
        }
        var projection = NativeDatasetReadPlanCodec.retainedExportProjection(request);
        NativeDatasetReadPlanCodec.requireRetainedReadBudget(request, projection);
        for (var split : request.getSplitsList()) {
            if (!ExactSourceReadContract.requiresExactFileReader(split)) continue;
            var source = ExactSourceReadContract.publicationScope(split).orElseThrow(() ->
                    new IllegalArgumentException("Retained exact file requires its original retained table root"));
            if (ExactSourceReadContract.locatorKind(source.format().name()) != ExactSourceLocatorKind.OBJECT_REVISION
                    || ExactSourceReadContract.isPaimonLogicalRead(split)
                    || ExactSourceReadContract.require(split).provider() != StorageType.S3) {
                throw new IllegalArgumentException("Retained exact file must use its qualified original S3 reader");
            }
        }
    }
}
