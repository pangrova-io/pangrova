package org.pangrova.protocol.shuffle.codec;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.protocol.execution.identity.TaskAttemptIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/** Capability-free intent for one complete untouched COMPUTE: frozen predecessors plus one exact gather writer. */
@Internal
public record OriginalAdaptiveShuffleIntent(String queryId, String ownerId, String incarnation, long fence,
        int stageId, long generation, String outputAllocation, List<PartitionIntent> partitions) {
    private static final int MAX_PARTITIONS = 16;
    private static final int MAX_BYTES = 65_536;

    public OriginalAdaptiveShuffleIntent {
        if (invalid(queryId) || invalid(ownerId) || invalid(incarnation) || invalid(outputAllocation)
                || fence <= 0 || stageId < 0 || generation <= 0) {
            throw new IllegalArgumentException("Invalid adaptive Shuffle authority identity");
        }
        partitions = List.copyOf(partitions);
        if (partitions.isEmpty() || partitions.size() > MAX_PARTITIONS) {
            throw new IllegalArgumentException("Adaptive Shuffle requires one complete bounded cohort");
        }
        for (int i = 0; i < partitions.size(); i++) {
            var part = partitions.get(i);
            if (part.partition() != i || part.inputAllocations().contains(outputAllocation)) {
                throw new IllegalArgumentException("Adaptive input and output allocations must remain distinct");
            }
        }
    }

    public record PartitionIntent(int partition, String attemptSha256, long deadlineEpochMs,
            List<String> inputAllocations) {
        public PartitionIntent {
            Sha256Digests.requireSha256(attemptSha256, "adaptive compute task attempt");
            inputAllocations = List.copyOf(inputAllocations);
            if (partition < 0 || deadlineEpochMs <= 0 || inputAllocations.isEmpty() || inputAllocations.size() > 2
                    || inputAllocations.stream().anyMatch(OriginalAdaptiveShuffleIntent::invalid)
                    || !inputAllocations.equals(inputAllocations.stream().distinct().sorted().toList())) {
                throw new IllegalArgumentException("Invalid adaptive Shuffle antecedents");
            }
        }
    }

    /** Projects only exact target-bound attempt identities, never copying any existing task grant. */
    public static OriginalAdaptiveShuffleIntent fromBoundRequests(List<TaskRequest> requests) {
        if (requests.isEmpty() || requests.size() > MAX_PARTITIONS) {
            throw new IllegalArgumentException("Invalid adaptive Shuffle cohort size");
        }
        var first = requests.get(0).getAttempt();
        var owner = first.getExecutionOwner();
        var output = requests.get(0).getExecutionOptions().getShuffle().getExecutionBinding().getShuffleId();
        var partitions = requests.stream().map(request -> {
            var attempt = request.getAttempt();
            var options = request.getExecutionOptions();
            var writer = options.getShuffle().getExecutionBinding();
            if (!first.getQueryOrJobId().equals(attempt.getQueryOrJobId())
                    || first.getStageId() != attempt.getStageId() || first.getPlanEpoch() != attempt.getPlanEpoch()
                    || !owner.equals(attempt.getExecutionOwner()) || !attempt.hasWorkerExecutionIdentity()
                    || attempt.getAttemptId() != 0 || options.hasWrite() || options.getDirectResultOutput()
                    || options.getShuffle().getPartitionCount() != 1 || !options.getShuffle().hasExecutionBinding()
                    || !writer.getShuffleId().equals(output) || writer.getPlanEpoch() != attempt.getPlanEpoch()
                    || !owner.equals(writer.getExecutionOwner()) || request.getSplitsCount() != 0
                    || request.getExchangeInputsList().stream().anyMatch(input -> !input.hasExternal()
                            || input.getExternal().hasReadCapability()
                            || !owner.equals(input.getExternal().getExecutionOwner()))) {
                throw new IllegalArgumentException("Adaptive Shuffle intent changed the exact task or allocation");
            }
            return new PartitionIntent(attempt.getPartitionId(), attemptDigest(attempt),
                    request.getDeadlineEpochMs(), request.getExchangeInputsList().stream()
                            .map(input -> input.getExternal().getShuffleId()).sorted().toList());
        }).sorted(Comparator.comparingInt(PartitionIntent::partition)).toList();
        return new OriginalAdaptiveShuffleIntent(first.getQueryOrJobId(), owner.getOwnerId(),
                owner.getOwnerIncarnation(), owner.getFencingToken(), first.getStageId(), first.getPlanEpoch(),
                output, partitions);
    }

    /** Encodes only the bounded, capability-free intent. */
    public byte[] encode() throws IOException {
        var encoded = CanonicalJsonMapper.writeValueAsBytes(this);
        if (encoded.length > MAX_BYTES) {
            throw new IllegalArgumentException("Adaptive Shuffle intent exceeds its bound");
        }
        return encoded;
    }

    /** Accepts only the canonical durable representation. */
    public static OriginalAdaptiveShuffleIntent decode(byte[] bytes) throws IOException {
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Adaptive Shuffle intent exceeds its bound");
        }
        var decoded = CanonicalJsonMapper.readValue(bytes, OriginalAdaptiveShuffleIntent.class);
        if (decoded == null || !Arrays.equals(bytes, decoded.encode())) {
            throw new IllegalArgumentException("Noncanonical adaptive Shuffle intent");
        }
        return decoded;
    }

    /** Caller has already authenticated the control peer; task write is never interchangeable with read. */
    public boolean covers(TaskAttemptId attempt, String allocation, long deadline, boolean writing) {
        var owner = attempt.getExecutionOwner();
        int index = attempt.getPartitionId();
        if (!queryId.equals(attempt.getQueryOrJobId()) || stageId != attempt.getStageId()
                || generation != attempt.getPlanEpoch() || !ownerId.equals(owner.getOwnerId())
                || !incarnation.equals(owner.getOwnerIncarnation()) || owner.getFencingToken() != fence
                || index < 0 || index >= partitions.size() || deadline <= 0) {
            return false;
        }
        var partition = partitions.get(index);
        return deadline <= partition.deadlineEpochMs()
                && Sha256Digests.equalSha256(partition.attemptSha256(), attemptDigest(attempt))
                && (writing ? outputAllocation.equals(allocation) : partition.inputAllocations().contains(allocation));
    }

    private static String attemptDigest(TaskAttemptId attempt) {
        TaskAttemptIdentity.requireValid(attempt);
        return Sha256Digests.sha256Hex(attempt.toByteArray());
    }

    private static boolean invalid(String value) { return value == null || value.isBlank() || value.length() > 256; }
}
