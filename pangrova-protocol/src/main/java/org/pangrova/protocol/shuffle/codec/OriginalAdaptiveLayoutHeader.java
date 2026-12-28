package org.pangrova.protocol.shuffle.codec;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Stable identity projection of an opaque adaptive proposal; this contains no Worker access or issuance grant. */
@Internal
public record OriginalAdaptiveLayoutHeader(UUID admission, String graphSha256, String requestSha256,
        int computeStage, String computeSha256, int terminalStage, int consumerCount, List<OriginalInput> inputs) {
    public static final int MAX_BYTES = 65_536;
    private static final int MAX_PARTITIONS = 256;
    private static final Set<String> TOP_LEVEL = Set.of("admission", "graphSha256", "requestSha256",
            "computeStage", "computeSha256", "terminalStage", "originalPartitions", "optimizer", "inputs", "consumers");
    private static final Set<String> INPUT_KEYS = Set.of("exchange", "producerStage", "generation", "allocation",
            "receiptSha256", "originalContentSha256", "originalWireSha256");

    public OriginalAdaptiveLayoutHeader {
        Objects.requireNonNull(admission);
        Sha256Digests.requireSha256(graphSha256, "original adaptive graph");
        Sha256Digests.requireSha256(requestSha256, "original adaptive request");
        Sha256Digests.requireSha256(computeSha256, "original adaptive compute");
        inputs = List.copyOf(inputs);
        var exchanges = inputs.stream().map(OriginalInput::exchange).toList();
        if (computeStage < 0 || terminalStage < 0 || terminalStage == computeStage
                || consumerCount <= 0 || consumerCount > MAX_PARTITIONS || inputs.isEmpty()
                || inputs.size() > 2 || !exchanges.equals(exchanges.stream().distinct().sorted().toList())
                || inputs.stream().map(OriginalInput::producerStage).distinct().count() != inputs.size()
                || inputs.stream().anyMatch(input -> input.producerStage() == computeStage
                        || input.producerStage() == terminalStage)) {
            throw new IllegalArgumentException("Invalid original adaptive plan identity");
        }
    }

    public record OriginalInput(String exchange, int producerStage, long generation, String allocation,
            String receiptSha256, String originalContentSha256, String originalWireSha256) {
        public OriginalInput {
            if (exchange == null || exchange.isBlank() || exchange.length() > 256 || producerStage < 0
                    || generation <= 0 || allocation == null || allocation.isBlank() || allocation.length() > 256) {
                throw new IllegalArgumentException("Invalid original adaptive predecessor");
            }
            Sha256Digests.requireSha256(receiptSha256, "observed adaptive receipt");
            Sha256Digests.requireSha256(originalContentSha256, "original adaptive content");
            Sha256Digests.requireSha256(originalWireSha256, "original adaptive finalization");
        }
    }

    /** Extracts identity for a transaction recheck. The coordinator still validates the full physical layout. */
    public static OriginalAdaptiveLayoutHeader inspect(byte[] opaque) throws IOException {
        if (opaque == null || opaque.length == 0 || opaque.length > MAX_BYTES) {
            throw new IllegalArgumentException("Original adaptive layout exceeds its bound");
        }
        var node = CanonicalJsonMapper.readValue(opaque, JsonNode.class);
        requireFields(node, TOP_LEVEL);
        if (!Arrays.equals(opaque, CanonicalJsonMapper.writeValueAsBytes(node))) {
            throw new IllegalArgumentException("Noncanonical original adaptive layout bytes");
        }
        var inputArray = requireDimensions(node);
        String rawAdmission = text(node, "admission");
        var admission = UUID.fromString(rawAdmission);
        if (!admission.toString().equals(rawAdmission)) {
            throw new IllegalArgumentException("Noncanonical original adaptive admission");
        }
        var inputs = new ArrayList<OriginalInput>(inputArray.size());
        for (var input : inputArray) {
            requireFields(input, INPUT_KEYS);
            var epoch = input.path("generation");
            if (!epoch.isIntegralNumber() || !epoch.canConvertToLong()) {
                throw new IllegalArgumentException("Invalid adaptive predecessor generation");
            }
            inputs.add(new OriginalInput(text(input, "exchange"), integer(input, "producerStage"),
                    epoch.longValue(), text(input, "allocation"), text(input, "receiptSha256"),
                    text(input, "originalContentSha256"), text(input, "originalWireSha256")));
        }
        return new OriginalAdaptiveLayoutHeader(admission, text(node, "graphSha256"), text(node, "requestSha256"),
                integer(node, "computeStage"), text(node, "computeSha256"), integer(node, "terminalStage"),
                node.path("consumers").size(), inputs);
    }

    private static JsonNode requireDimensions(JsonNode node) {
        var inputArray = node.path("inputs");
        var consumers = node.path("consumers");
        int width = integer(node, "originalPartitions");
        if (!inputArray.isArray() || inputArray.isEmpty() || inputArray.size() > 2
                || !consumers.isArray() || consumers.isEmpty() || consumers.size() > MAX_PARTITIONS
                || !node.path("optimizer").isObject() || width < 2 || width > MAX_PARTITIONS) {
            throw new IllegalArgumentException("Original adaptive layout has invalid dimensions");
        }
        return inputArray;
    }

    private static void requireFields(JsonNode node, Set<String> fields) {
        if (node == null || !node.isObject() || node.size() != fields.size()
                || fields.stream().anyMatch(key -> !node.has(key))) {
            throw new IllegalArgumentException("Invalid fields for original adaptive layout");
        }
    }

    private static String text(JsonNode node, String field) {
        var value = node.path(field);
        if (!value.isTextual()) throw new IllegalArgumentException("Invalid text field in original adaptive layout");
        return value.textValue();
    }

    private static int integer(JsonNode node, String field) {
        var value = node.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new IllegalArgumentException("Invalid integer field in original adaptive layout");
        }
        return value.intValue();
    }
}
