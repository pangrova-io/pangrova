package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.coordinator.query.stage.ShuffleInputLayout;
import org.pangrova.planner.adaptivequery.AdaptiveQueryConfig;
import org.pangrova.planner.api.adaptivequery.PartitionGroup;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange;

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;

/** Capability-free proposal bytes. Committing them still requires the original query's live recovery authority. */
record AdaptiveComputeLayoutDecision(UUID admission, String graphSha256, String requestSha256,
        int computeStage, String computeSha256, int terminalStage, int originalPartitions,
        AdaptiveQueryConfig optimizer, List<InputFact> inputs, List<ConsumerFact> consumers) {
    private static final int MAX_BYTES = 65_536;
    private static final int MAX_PARTITIONS = 256;

    AdaptiveComputeLayoutDecision {
        Objects.requireNonNull(admission);
        Objects.requireNonNull(optimizer);
        Sha256Digests.requireSha256(graphSha256, "original graph");
        Sha256Digests.requireSha256(requestSha256, "original request");
        Sha256Digests.requireSha256(computeSha256, "original compute stage");
        inputs = List.copyOf(inputs);
        consumers = List.copyOf(consumers);
        if (computeStage < 0 || terminalStage < 0 || computeStage == terminalStage
                || originalPartitions < 2 || originalPartitions > MAX_PARTITIONS
                || inputs.isEmpty() || inputs.size() > 2
                || consumers.isEmpty() || consumers.size() > MAX_PARTITIONS
                || !inputs.stream().map(InputFact::exchange).toList().equals(
                        inputs.stream().map(InputFact::exchange).distinct().sorted().toList())) {
            throw new IllegalArgumentException("Invalid adaptive decision scope or roster");
        }
        var layout = new ShuffleInputLayout(originalPartitions,
                consumers.stream().map(ConsumerFact::consumer).toList());
        var exchanges = inputs.stream().map(InputFact::exchange).collect(Collectors.toUnmodifiableSet());
        if (layout.consumers().stream().anyMatch(consumer -> !exchanges.containsAll(consumer.ranges().keySet()))) {
            throw new IllegalArgumentException("Adaptive decision includes an unknown exchange");
        }
    }

    record InputFact(String exchange, int producerStage, long generation, String allocation, String receiptSha256,
            String originalContentSha256, String originalWireSha256) {
        InputFact {
            if (exchange == null || exchange.isBlank() || producerStage < 0 || generation <= 0
                    || allocation == null || allocation.isBlank()) {
                throw new IllegalArgumentException("Invalid adaptive input identity");
            }
            Sha256Digests.requireSha256(receiptSha256, "original adaptive input receipt");
            Sha256Digests.requireSha256(originalContentSha256, "original adaptive input content");
            Sha256Digests.requireSha256(originalWireSha256, "original adaptive input finalization");
        }

        static InputFact from(AdaptiveQueryRecoveryPreparation.Input input) throws IOException {
            ShuffleCommitReceipt receipt = input.publication();
            var publication = receipt.publication();
            var partFacts = new TreeMap<>(receipt.partitions());
            var canonical = CanonicalJsonMapper.writeValueAsBytes(new ReceiptFact(
                    receipt.producerCount(), receipt.producerSetSha256(), partFacts));
            return new InputFact(input.edge().exchangeId(), publication.stageId(), publication.generation(),
                    publication.allocationId(), Sha256Digests.sha256Hex(canonical),
                    input.originalContentSha256(), input.originalWireSha256());
        }
    }

    private record ReceiptFact(int producers, String producerSetSha256,
                               Map<Integer, ShuffleCommitReceipt.Partition> partitions) {}

    record ConsumerFact(PartitionGroup partitions, List<RangeFact> ranges) {
        ConsumerFact {
            Objects.requireNonNull(partitions);
            ranges = List.copyOf(ranges);
            var names = ranges.stream().map(RangeFact::exchange).toList();
            if (names.size() > 2 || !names.equals(names.stream().distinct().sorted().toList())) {
                throw new IllegalArgumentException("Noncanonical adaptive consumer exchange order");
            }
        }

        ShuffleInputLayout.Consumer consumer() {
            return new ShuffleInputLayout.Consumer(partitions, ranges.stream().collect(
                    Collectors.toUnmodifiableMap(RangeFact::exchange, RangeFact::range)));
        }
    }

    record RangeFact(String exchange, ReadRange range) {
        RangeFact {
            if (exchange == null || exchange.isBlank()) throw new IllegalArgumentException("Invalid range exchange");
            Objects.requireNonNull(range);
        }
    }

    static AdaptiveComputeLayoutDecision propose(AdaptiveQueryRecoveryPreparation.Observed observed,
            AdaptiveQueryConfig optimizer) throws IOException {
        Objects.requireNonNull(optimizer);
        if (!optimizer.equals(observed.frozenPolicy())) {
            throw new IllegalArgumentException("Adaptive layout differs from the original observed input policy");
        }
        var suffix = observed.suffix();
        var layout = observed.proposeLayout(optimizer);
        var inputs = new java.util.ArrayList<InputFact>(observed.inputs().size());
        for (var input : observed.inputs()) inputs.add(InputFact.from(input));
        inputs.sort(Comparator.comparing(InputFact::exchange));
        return new AdaptiveComputeLayoutDecision(observed.admission(), observed.graphSha256(),
                observed.requestSha256(), suffix.compute().stageId(), suffix.compute().sha256(),
                suffix.output().stageId(), suffix.compute().parallelism(), optimizer, inputs,
                layout.consumers().stream().map(consumer -> new ConsumerFact(consumer.partitions(),
                        consumer.ranges().entrySet().stream().sorted(Map.Entry.comparingByKey())
                                .map(entry -> new RangeFact(entry.getKey(), entry.getValue())).toList())).toList());
    }

    ShuffleInputLayout inputLayout() {
        return new ShuffleInputLayout(originalPartitions, consumers.stream().map(ConsumerFact::consumer).toList());
    }

    /** Revalidates the same frozen algorithm inputs, never substituting the successor's current optimizer policy. */
    void requireSameObservation(AdaptiveQueryRecoveryPreparation.Observed observed,
            AdaptiveQueryConfig authorizedOriginalPolicy) throws IOException {
        if (!optimizer.equals(authorizedOriginalPolicy) || !equals(propose(observed, authorizedOriginalPolicy))) {
            throw new IllegalArgumentException("Adaptive layout differs from the original observed input");
        }
    }

    byte[] encode() throws IOException {
        byte[] bytes = CanonicalJsonMapper.writeValueAsBytes(this);
        requireBound(bytes);
        return bytes;
    }

    static AdaptiveComputeLayoutDecision decode(byte[] bytes) throws IOException {
        requireBound(bytes);
        var decoded = CanonicalJsonMapper.readValue(bytes, AdaptiveComputeLayoutDecision.class);
        if (decoded == null || !Arrays.equals(bytes, decoded.encode())) {
            throw new IllegalArgumentException("Noncanonical adaptive compute layout");
        }
        return decoded;
    }

    private static void requireBound(byte[] bytes) {
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Adaptive compute layout exceeds its bound");
        }
    }
}
