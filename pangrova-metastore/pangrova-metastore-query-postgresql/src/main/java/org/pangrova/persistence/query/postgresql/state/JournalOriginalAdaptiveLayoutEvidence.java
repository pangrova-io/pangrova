package org.pangrova.persistence.query.postgresql.state;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveLayoutHeader;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.io.IOException;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Collectors;

/** Checks a candidate against original, locked journal observations. Validation alone changes no state. */
final class JournalOriginalAdaptiveLayoutEvidence {
    private JournalOriginalAdaptiveLayoutEvidence() { }

    static boolean matches(Checkpoint observed, String queryId, String authenticatedRequestSha256,
            OriginalAdaptiveLayoutHeader candidate) throws IOException {
        if (observed.observedDrain() != RecoveredTaskDrainOutcome.CONFIRMED
                || !observed.eventId().equals(candidate.admission())
                || !Sha256Digests.equalSha256(authenticatedRequestSha256, candidate.requestSha256())) {
            return false;
        }
        var graph = CanonicalJsonMapper.readValue(observed.bytes(), JsonNode.class);
        if (!matchesOriginalGraph(graph, candidate)) return false;
        var issued = observed.originalIssuances().stream().map(task -> task.stageId())
                .collect(Collectors.toUnmodifiableSet());
        if (issued.contains(candidate.computeStage()) || issued.contains(candidate.terminalStage())
                || observed.shuffle().keySet().stream().anyMatch(attempt -> attempt.stage() == candidate.computeStage()
                        || attempt.stage() == candidate.terminalStage())) {
            return false;
        }
        for (var input : candidate.inputs()) {
            if (!issued.contains(input.producerStage()) || !matchesPublication(observed, queryId, candidate, input)) {
                return false;
            }
        }
        return true;
    }

    /** Verify that one exact frozen output allocation and all sealed partitions agree before any send. */
    static boolean matchesIssuance(ExecutionAnchor claim, OriginalAdaptiveLayoutHeader layout, long generation,
            byte[] registration, List<TaskStateEvent> cohort) throws IOException {
        int count = layout.consumerCount();
        if (count > QueryStateJournal.MAX_TASK_ISSUANCE_BATCH || cohort.size() != count || generation <= 0) {
            return false;
        }
        if (registeredOutput(claim, layout, generation, registration) == null) {
            return false;
        }
        var seen = new BitSet(count);
        for (var event : cohort) {
            int part = matchingPartition(event, claim, layout.computeStage(), generation);
            if (part < 0 || part >= count || seen.get(part)) {
                return false;
            }
            seen.set(part);
        }
        return seen.cardinality() == count;
    }

    static boolean matchesGrantIntent(ExecutionAnchor claim, OriginalAdaptiveLayoutHeader layout,
            byte[] registration, OriginalAdaptiveShuffleIntent intent) throws IOException {
        String output = registeredOutput(claim, layout, intent.generation(), registration);
        var inputs = layout.inputs().stream().map(OriginalAdaptiveLayoutHeader.OriginalInput::allocation)
                .distinct().sorted().toList();
        return claim.executionId().equals(intent.queryId()) && claim.ownerId().equals(intent.ownerId())
                && claim.ownerIncarnation().equals(intent.incarnation()) && claim.fencingToken() == intent.fence()
                && layout.computeStage() == intent.stageId() && layout.consumerCount() == intent.partitions().size()
                && intent.outputAllocation().equals(output) && intent.partitions().stream().allMatch(part ->
                        part.inputAllocations().equals(inputs)
                                && part.deadlineEpochMs() <= claim.expiresAt().toEpochMilli());
    }

    static boolean matchesReservedGrant(ExecutionAnchor claim, OriginalAdaptiveLayoutHeader layout, long generation,
            byte[] registration, OriginalAdaptiveShuffleIntent intent, List<TaskStateEvent> cohort) throws IOException {
        if (intent == null || intent.generation() != generation || !matchesGrantIntent(claim, layout, registration,
                intent)) {
            return false;
        }
        for (var event : cohort) {
            var seal = TaskAdmissionSealRequest.parseFrom(event.issuance().admissionSeal());
            int index = seal.getAttempt().getPartitionId();
            if (index < 0 || index >= intent.partitions().size()
                    || intent.partitions().get(index).deadlineEpochMs() != seal.getDeadlineEpochMs()
                    || !intent.covers(seal.getAttempt(), intent.outputAllocation(), seal.getDeadlineEpochMs(), true)) {
                return false;
            }
        }
        return true;
    }

    private static String registeredOutput(ExecutionAnchor claim, OriginalAdaptiveLayoutHeader layout,
            long generation, byte[] registration) throws IOException {
        int count = layout.consumerCount();
        var registered = CanonicalJsonMapper.readValue(registration, JsonNode.class);
        if (registered == null || !registered.isObject() || count <= 0
                || count > QueryStateJournal.MAX_TASK_ISSUANCE_BATCH || generation <= 0) {
            return null;
        }
        var publication = registered.path("publication");
        var allocation = registered.path("allocation");
        var owner = registered.path("issuingOwner");
        String exactAllocation = publication.path("allocationId").asText();
        var producerSha = HexFormat.of().formatHex(ShuffleProducerSetChecksum.forContiguousPartitions(
                claim.executionId(), layout.computeStage(), generation, count));
        if (!Sha256Digests.equalSha256(registered.path("graphSha256").asText(), layout.graphSha256())
                || !claim.executionId().equals(publication.path("queryId").asText())
                || !exactNumber(publication.path("stageId"), layout.computeStage())
                || !exactNumber(publication.path("generation"), generation)
                || exactAllocation.isBlank() || !exactAllocation.equals(allocation.path("shuffleId").asText())
                || !exactNumber(registered.path("producerCount"), count)
                || !exactNumber(registered.path("partitionCount"), 1)
                || !Sha256Digests.equalSha256(registered.path("producerSetSha256").asText(), producerSha)
                || !claim.ownerId().equals(owner.path("ownerId").asText())
                || !claim.ownerIncarnation().equals(owner.path("ownerIncarnation").asText())
                || !exactNumber(owner.path("fencingToken"), claim.fencingToken())) {
            return null;
        }
        return exactAllocation;
    }

    private static int matchingPartition(TaskStateEvent event, ExecutionAnchor claim, int stage, long generation)
            throws IOException {
        var issuance = event.issuance();
        if (issuance == null || issuance.physicalWrite() != null || issuance.managedSourceReads() != null
                || issuance.drainIdentity() == null || !issuance.drainIdentity().remoteShuffle()
                || !claim.executionId().equals(event.queryId()) || event.stageId() != stage
                || !claim.ownerId().equals(event.context().coordinatorId())
                || !claim.ownerIncarnation().equals(issuance.ownerIncarnation())
                || issuance.fencingToken() != claim.fencingToken()) {
            return -1;
        }
        var seal = TaskAdmissionSealRequest.parseFrom(issuance.admissionSeal());
        CanonicalTaskAdmissionSeals.validate(seal, event.taskId());
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (!attempt.hasWorkerExecutionIdentity() || !attempt.getQueryOrJobId().equals(claim.executionId())
                || attempt.getStageId() != stage || attempt.getPlanEpoch() != generation
                || !claim.ownerId().equals(owner.getOwnerId())
                || !claim.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || owner.getFencingToken() != claim.fencingToken()
                || !Sha256Digests.matchesSha256(attempt.toByteArray(), issuance.drainIdentity().attemptSha256())) {
            return -1;
        }
        return attempt.getPartitionId();
    }

    static boolean validPublication(byte[] bytes) throws IOException {
        var node = CanonicalJsonMapper.readValue(bytes, JsonNode.class);
        return node != null && node.isObject() && node.size() == 2
                && Sha256Digests.isSha256Hex(node.path("contentSha256").asText())
                && Sha256Digests.isSha256Hex(node.path("wireSha256").asText())
                && java.util.Arrays.equals(bytes, CanonicalJsonMapper.writeValueAsBytes(node));
    }

    private static boolean matchesOriginalGraph(JsonNode graph, OriginalAdaptiveLayoutHeader candidate) {
        if (graph == null || !graph.isObject()) return false;
        var predecessors = graph.path("resultProducers");
        return Sha256Digests.equalSha256(graph.path("graphSha256").asText(), candidate.graphSha256())
                && exactNumber(graph.path("resultStage"), candidate.terminalStage())
                && exactNumber(graph.path("resultPartitions"), 1)
                && predecessors.isArray() && predecessors.size() == 1
                && exactNumber(predecessors.get(0), candidate.computeStage());
    }

    private static boolean matchesPublication(Checkpoint observed, String queryId, OriginalAdaptiveLayoutHeader plan,
            OriginalAdaptiveLayoutHeader.OriginalInput input) throws IOException {
        var attempt = new ShuffleAttempt(input.producerStage(), input.generation());
        var evidence = observed.shuffle().get(attempt);
        if (evidence == null || evidence.publication() == null) return false;
        var registration = CanonicalJsonMapper.readValue(evidence.registration(), JsonNode.class);
        var committed = CanonicalJsonMapper.readValue(evidence.publication(), JsonNode.class);
        if (registration == null || committed == null || !registration.isObject() || !committed.isObject()) {
            return false;
        }
        var publication = registration.path("publication");
        return queryId.equals(publication.path("queryId").asText())
                && input.allocation().equals(publication.path("allocationId").asText())
                && exactNumber(publication.path("stageId"), input.producerStage())
                && exactNumber(publication.path("generation"), input.generation())
                && Sha256Digests.equalSha256(registration.path("graphSha256").asText(), plan.graphSha256())
                && Sha256Digests.equalSha256(committed.path("contentSha256").asText(), input.originalContentSha256())
                && Sha256Digests.equalSha256(committed.path("wireSha256").asText(), input.originalWireSha256());
    }

    private static boolean exactNumber(JsonNode value, long expected) {
        return value.isIntegralNumber() && value.canConvertToLong() && value.longValue() == expected;
    }
}
