package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;

/** Immutable, capability-free values that a later authorized compilation must match. */
record LiveQueryRecoveryCheckpoint(UUID admissionEvent, int resultStage, SnapshotReadFence input,
        String graphSha256, String policiesSha256, int resultPartitions, List<Integer> resultProducers,
        org.pangrova.planner.adaptivequery.AdaptiveQueryConfig adaptivePolicy) {
    private static final int MAX_BYTES = 65_536;

    LiveQueryRecoveryCheckpoint {
        Objects.requireNonNull(admissionEvent, "original acceptance");
        Objects.requireNonNull(input, "original exact inputs");
        Objects.requireNonNull(adaptivePolicy, "original optimizer policy");
        resultProducers = List.copyOf(resultProducers);
        if (!resultProducers.equals(resultProducers.stream().distinct().sorted().toList())
                || resultProducers.stream().anyMatch(stage -> stage < 0 || stage == resultStage)) {
            throw new IllegalArgumentException("Invalid original result producer projection");
        }
        if (resultStage < 0 || resultPartitions < 1 || !Sha256Digests.isSha256Hex(graphSha256)
                || !Sha256Digests.isSha256Hex(policiesSha256)) {
            throw new IllegalArgumentException("Invalid live query recovery checkpoint");
        }
    }

    LiveQueryRecoveryCheckpoint(UUID admission, int resultStage, SnapshotReadFence input, String graphSha256,
            String policiesSha256, int resultPartitions, List<Integer> resultProducers) {
        this(admission, resultStage, input, graphSha256, policiesSha256, resultPartitions, resultProducers,
                org.pangrova.planner.adaptivequery.AdaptiveQueryConfig.DISABLED);
    }

    static LiveQueryRecoveryCheckpoint capture(UUID originalAdmission, SnapshotReadFence input,
            AuthorizedStageGraph graph, Map<String, PolicySnapshot> originalPolicies) {
        return capture(originalAdmission, input, graph, originalPolicies,
                org.pangrova.planner.adaptivequery.AdaptiveQueryConfig.DISABLED);
    }

    static LiveQueryRecoveryCheckpoint capture(UUID originalAdmission, SnapshotReadFence input,
            AuthorizedStageGraph graph, Map<String, PolicySnapshot> originalPolicies,
            org.pangrova.planner.adaptivequery.AdaptiveQueryConfig adaptivePolicy) {
        var sources = new java.util.HashSet<>(input.additionalSources().keySet());
        sources.add(input.source());
        if (graph.terminalPurpose() != StageTerminalPurpose.QUERY_RESULT
                || !sources.equals(originalPolicies.keySet())) {
            throw new IllegalArgumentException("Checkpoint requires an ordinary query with exact policy observations");
        }
        var result = graph.stages().stream().filter(stage -> stage.taskType().equals("OUTPUT"))
                .findFirst().orElseThrow();
        var incoming = graph.transfers().stream().filter(edge -> edge.downstreamStageId() == result.stageId()).toList();
        var producers = incoming.stream().allMatch(edge -> edge.requireComplete())
                ? incoming.stream().map(edge -> edge.upstreamStageId()).distinct().sorted().toList()
                : List.<Integer>of();
        return new LiveQueryRecoveryCheckpoint(originalAdmission, result.stageId(), input,
                graph.sha256(), policyFingerprint(originalPolicies), result.parallelism(), producers, adaptivePolicy);
    }

    void requireSameRead(UUID originalAdmission, SnapshotReadFence currentInputs, AuthorizedStageGraph currentGraph,
            Map<String, PolicySnapshot> currentPolicies) {
        if (!equals(capture(originalAdmission, currentInputs, currentGraph, currentPolicies, adaptivePolicy))) {
            throw new IllegalStateException("Recovery requires the original protected plan, snapshots and policies");
        }
    }

    byte[] encode() throws IOException {
        var bytes = CanonicalJsonMapper.writeValueAsBytes(this);
        if (bytes.length > MAX_BYTES) throw new IllegalArgumentException("Query recovery checkpoint is too large");
        return bytes;
    }

    static LiveQueryRecoveryCheckpoint decode(byte[] bytes) throws IOException {
        if (bytes.length == 0 || bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Invalid live query recovery checkpoint length");
        }
        var checkpoint = CanonicalJsonMapper.readValue(bytes, LiveQueryRecoveryCheckpoint.class);
        if (checkpoint == null || !Arrays.equals(bytes, checkpoint.encode())) {
            throw new IllegalArgumentException("Noncanonical live query recovery checkpoint");
        }
        return checkpoint;
    }

    static String policyFingerprint(Map<String, PolicySnapshot> originals) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            try (var out = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
                text(out, "pangrova/live-query-read/policies/v1");
                out.writeInt(originals.size());
                for (var table : new TreeMap<>(originals).entrySet()) {
                    text(out, table.getKey());
                    var policy = table.getValue();
                    out.writeBoolean(policy.rowFilter().isPresent());
                    if (policy.rowFilter().isPresent()) text(out, policy.rowFilter().orElseThrow());
                    out.writeInt(policy.columnMasks().size());
                    for (var column : new TreeMap<>(policy.columnMasks()).entrySet()) {
                        text(out, column.getKey());
                        out.writeBoolean(column.getValue().isPresent());
                        if (column.getValue().isPresent()) text(out, column.getValue().orElseThrow());
                    }
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (IOException | NoSuchAlgorithmException failure) {
            throw new IllegalStateException("Cannot fingerprint original read policy", failure);
        }
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
