package org.pangrova.protocol.catalog;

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
import java.util.Objects;

/** Capability-free projection of the exact bound result cohort. This record never grants object access. */
@Internal
public record OriginalResultReadIntent(String queryId, String coordinatorId, String incarnation, long fence,
        int stageId, List<PartitionIntent> partitions) {
    private static final int MAX_ENCODED_BYTES = 65_536;

    public OriginalResultReadIntent {
        if (invalid(queryId) || invalid(coordinatorId) || invalid(incarnation) || fence <= 0 || stageId < 0) {
            throw new IllegalArgumentException("Invalid recovered query read scope");
        }
        partitions = List.copyOf(partitions);
        if (partitions.isEmpty() || partitions.size() > 16) {
            throw new IllegalArgumentException("Original result exceeds the bounded physical cohort");
        }
        for (int index = 0; index < partitions.size(); index++) {
            if (partitions.get(index).partition() != index) {
                throw new IllegalArgumentException("Original result partition roster is incomplete");
            }
        }
    }

    /** Does not carry a prior bearer grant, volatile endpoint authorization or Worker result. */
    public record PartitionIntent(int partition, String attemptSha256, long deadlineEpochMs,
            List<String> allocations) {
        public PartitionIntent {
            Sha256Digests.requireSha256(attemptSha256, "original result task attempt");
            allocations = List.copyOf(allocations);
            if (partition < 0 || deadlineEpochMs <= 0 || allocations.isEmpty() || allocations.size() > 32
                    || allocations.stream().anyMatch(OriginalResultReadIntent::invalid)
                    || !allocations.equals(allocations.stream().distinct().sorted().toList())) {
                throw new IllegalArgumentException("Invalid recovered result partition read intent");
            }
        }
    }

    /** Projects the target-bound Native requests before any read capability has been minted. */
    public static OriginalResultReadIntent fromBoundRequests(List<TaskRequest> requests) {
        var frozen = List.copyOf(requests);
        if (frozen.isEmpty() || frozen.size() > 16) {
            throw new IllegalArgumentException("Invalid recovered result cohort size");
        }
        var first = frozen.get(0).getAttempt();
        var owner = first.getExecutionOwner();
        var partitions = frozen.stream().map(request -> {
            var attempt = request.getAttempt();
            if (!first.getQueryOrJobId().equals(attempt.getQueryOrJobId())
                    || first.getStageId() != attempt.getStageId() || !owner.equals(attempt.getExecutionOwner())
                    || request.getExchangeInputsList().stream().anyMatch(binding ->
                            !binding.hasExternal() || binding.getExternal().hasReadCapability())) {
                throw new IllegalArgumentException("Read intent contains a different owner, scope or existing grant");
            }
            return new PartitionIntent(attempt.getPartitionId(), attemptSha256(attempt), request.getDeadlineEpochMs(),
                    request.getExchangeInputsList().stream().map(edge -> edge.getExternal().getShuffleId())
                            .distinct().sorted().toList());
        }).sorted(Comparator.comparingInt(PartitionIntent::partition)).toList();
        return new OriginalResultReadIntent(first.getQueryOrJobId(), owner.getOwnerId(), owner.getOwnerIncarnation(),
                owner.getFencingToken(), first.getStageId(), partitions);
    }

    /** Returns the exact bounded storage representation. */
    public byte[] encode() throws IOException {
        var bytes = CanonicalJsonMapper.writeValueAsBytes(this);
        if (bytes.length > MAX_ENCODED_BYTES) {
            throw new IllegalArgumentException("Original result read intent exceeds its bound");
        }
        return bytes;
    }

    /** Opens only the canonical storage representation. */
    public static OriginalResultReadIntent decode(byte[] bytes) throws IOException {
        if (bytes.length == 0 || bytes.length > MAX_ENCODED_BYTES) {
            throw new IllegalArgumentException("Original result read intent exceeds its bound");
        }
        var decoded = CanonicalJsonMapper.readValue(bytes, OriginalResultReadIntent.class);
        if (decoded == null || !Arrays.equals(bytes, decoded.encode())) {
            throw new IllegalArgumentException("Noncanonical original result read intent");
        }
        return decoded;
    }

    /** Bound for a particular allocation; no writer, cleanup or control operation is represented. */
    public boolean covers(TaskAttemptId attempt, String allocation, long deadline) {
        Objects.requireNonNull(attempt);
        var owner = attempt.getExecutionOwner();
        int partition = attempt.getPartitionId();
        if (!queryId.equals(attempt.getQueryOrJobId()) || stageId != attempt.getStageId()
                || !coordinatorId.equals(owner.getOwnerId()) || !incarnation.equals(owner.getOwnerIncarnation())
                || fence != owner.getFencingToken() || partition < 0 || partition >= partitions.size()) {
            return false;
        }
        var fact = partitions.get(partition);
        return deadline > 0 && deadline <= fact.deadlineEpochMs() && fact.allocations().contains(allocation)
                && fact.attemptSha256().equals(attemptSha256(attempt));
    }

    private static String attemptSha256(TaskAttemptId attempt) {
        TaskAttemptIdentity.requireValid(attempt);
        return Sha256Digests.sha256Hex(attempt.toByteArray());
    }

    private static boolean invalid(String value) { return value == null || value.isBlank() || value.length() > 256; }
}
