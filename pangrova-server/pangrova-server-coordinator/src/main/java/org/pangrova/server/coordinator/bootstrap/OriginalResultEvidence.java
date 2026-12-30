package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.protocol.catalog.OriginalResultReadIntent;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.io.IOException;
import java.util.List;

/** Exact physical input set and pre-dispatch result seals of the original query. */
final class OriginalResultEvidence {
    private OriginalResultEvidence() {}

    static boolean matchesOriginalAllocations(Checkpoint witnessed, OriginalResultReadIntent intent)
            throws IOException {
        try {
            var graph = CanonicalJsonMapper.readTree(
                    new String(witnessed.bytes(), java.nio.charset.StandardCharsets.UTF_8));
            var graphDigest = graph.path("graphSha256");
            if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(graphDigest.asText(""))) return false;
            var producers = new java.util.HashSet<Integer>();
            graph.path("resultProducers").forEach(stage -> producers.add(stage.intValue()));
            var allocations = new java.util.TreeSet<String>();
            for (var entry : witnessed.shuffle().entrySet()) {
                if (entry.getValue().publication() == null || !producers.contains(entry.getKey().stage())) continue;
                var registration = CanonicalJsonMapper.readTree(new String(
                        entry.getValue().registration(), java.nio.charset.StandardCharsets.UTF_8));
                var publication = registration.path("publication");
                String allocation = publication.path("allocationId").asText("");
                if (allocation.isBlank() || !intent.queryId().equals(publication.path("queryId").asText())
                        || !exactInteger(publication.path("stageId"), entry.getKey().stage())
                        || !publication.path("generation").isIntegralNumber()
                        || publication.path("generation").longValue() != entry.getKey().epoch()
                        || !registration.path("graphSha256").equals(graphDigest)
                        || !allocations.add(allocation)) {
                    return false;
                }
            }
            return allocations.size() == producers.size() && intent.partitions().stream()
                    .allMatch(part -> part.allocations().equals(List.copyOf(allocations)));
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IOException("Invalid original shuffle allocation proof", malformed);
        }
    }

    static boolean exactReservedSeals(OriginalResultReadIntent intent, List<TaskStateEvent> cohort)
            throws com.google.protobuf.InvalidProtocolBufferException {
        if (intent.partitions().size() != cohort.size()) return false;
        var seen = new java.util.HashSet<Integer>();
        for (var event : cohort) {
            var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(event.issuance().admissionSeal());
            org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.validate(seal, event.taskId());
            var attempt = seal.getAttempt();
            int partition = attempt.getPartitionId();
            if (partition < 0 || partition >= intent.partitions().size() || !seen.add(partition)) return false;
            var reserved = intent.partitions().get(partition);
            if (seal.getDeadlineEpochMs() != reserved.deadlineEpochMs()
                    || !intent.covers(attempt, reserved.allocations().get(0), seal.getDeadlineEpochMs())
                    || !reserved.attemptSha256().equals(event.issuance().drainIdentity().attemptSha256())) {
                return false;
            }
        }
        return true;
    }

    static boolean matchesResultTopology(Checkpoint witnessed, int stage, int resultPartitions) {
        try {
            var topology = CanonicalJsonMapper.readTree(
                    new String(witnessed.bytes(), java.nio.charset.StandardCharsets.UTF_8));
            var expectedStage = topology.path("resultStage");
            var expectedPartitions = topology.path("resultPartitions");
            var predecessors = topology.path("resultProducers");
            if (!exactInteger(expectedStage, stage) || !exactInteger(expectedPartitions, resultPartitions)
                    || !predecessors.isArray() || predecessors.isEmpty()) {
                return false;
            }
            var issuedStages = new java.util.HashSet<Integer>();
            witnessed.originalIssuances().forEach(task -> issuedStages.add(task.stageId()));
            int previous = -1;
            for (var producer : predecessors) {
                if (!producer.isIntegralNumber() || !producer.canConvertToInt()
                        || producer.intValue() <= previous || producer.intValue() == stage
                        || !issuedStages.contains(producer.intValue())
                        || !hasUniqueFinalizedInput(witnessed, producer.intValue())) {
                    return false;
                }
                previous = producer.intValue();
            }
            return true;
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            return false;
        }
    }

    private static boolean hasUniqueFinalizedInput(Checkpoint witnessed, int stage) {
        return witnessed.shuffle().entrySet().stream()
                .filter(entry -> entry.getKey().stage() == stage && entry.getValue().publication() != null)
                .limit(2).count() == 1;
    }

    private static boolean exactInteger(com.fasterxml.jackson.databind.JsonNode value, int expected) {
        return value.isIntegralNumber() && value.canConvertToInt() && value.intValue() == expected;
    }

    static boolean mayAwaitInitialAdaptiveRetry(Checkpoint observed) throws java.io.IOException {
        if (observed.observedDrain() != RecoveredTaskDrainOutcome.CONFIRMED) return false;
        var graph = CanonicalJsonMapper.readValue(observed.bytes(), com.fasterxml.jackson.databind.JsonNode.class);
        var producers = graph.path("resultProducers");
        if (!graph.path("adaptivePolicy").path("enabled").isBoolean()
                || !graph.path("adaptivePolicy").path("enabled").booleanValue()
                || !exactInteger(graph.path("resultPartitions"), 1) || !graph.path("resultStage").isIntegralNumber()
                || !producers.isArray() || producers.size() != 1 || !producers.get(0).isIntegralNumber()) return false;
        int result = graph.path("resultStage").asInt();
        int compute = producers.get(0).asInt();
        boolean outputAlreadyAllocated = observed.shuffle().keySet().stream()
                .anyMatch(key -> key.stage() == result || key.stage() == compute);
        if (result < 0 || compute < 0 || result == compute || outputAlreadyAllocated) {
            return false;
        }
        var parentStages = observed.originalIssuances().stream().map(TaskStateEvent::stageId).distinct().toList();
        return !parentStages.isEmpty() && parentStages.size() <= 2 && parentStages.stream().allMatch(parent ->
                parent != result && parent != compute && hasUniqueFinalizedInput(observed, parent));
    }

}
