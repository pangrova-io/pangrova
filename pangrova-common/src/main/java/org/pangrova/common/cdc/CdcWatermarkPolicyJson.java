package org.pangrova.common.cdc;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.ArrayList;
import java.util.UUID;

/** One exact JSON encoding used by journal and private enrolled progress authority. */
public final class CdcWatermarkPolicyJson {
    private static final ObjectMapper JSON = new ObjectMapper();

    private CdcWatermarkPolicyJson() {}

    /** Encode the exact typed policy; the fingerprint independently hashes its typed coordinates. */
    public static String encode(CdcWatermarkPolicy policy) {
        var root = JSON.createObjectNode();
        root.put("version", 1);
        root.put("policyId", policy.policyId().toString());
        var delay = root.putObject("allowedLateness");
        delay.put("seconds", policy.allowedLateness().getSeconds());
        delay.put("nanos", policy.allowedLateness().getNano());
        var inventory = root.putObject("inventory");
        inventory.put("provider", policy.inventory().provider());
        inventory.put("incarnation", policy.inventory().incarnation());
        var partitions = inventory.putArray("partitions");
        for (var extent : policy.inventory().partitions()) {
            var node = partitions.addObject();
            node.put("topic", extent.topic());
            node.put("partition", extent.partition());
            node.put("beginOffset", extent.beginOffset());
            node.put("endOffset", extent.endOffset());
        }
        try {
            return JSON.writeValueAsString(root);
        } catch (JsonProcessingException impossible) {
            throw new IllegalStateException("Unexpected CDC watermark policy encoding failure", impossible);
        }
    }

    /** Decode canonical policy metadata without inferring an absent source coordinate. */
    public static CdcWatermarkPolicy decode(String encoded) {
        try {
            var root = JSON.readTree(encoded);
            if (root == null || !root.isObject() || root.size() != 4 || integral(root, "version") != 1) {
                throw new IllegalArgumentException("Invalid CDC watermark policy");
            }
            var delay = root.path("allowedLateness");
            var inventory = root.path("inventory");
            if (!delay.isObject() || delay.size() != 2 || !inventory.isObject() || inventory.size() != 3
                    || !inventory.path("partitions").isArray()) {
                throw new IllegalArgumentException("Invalid CDC watermark policy shape");
            }
            long nanos = integral(delay, "nanos");
            if (!java.time.temporal.ChronoField.NANO_OF_SECOND.range().isValidValue(nanos)) {
                throw new IllegalArgumentException("Invalid CDC watermark lateness nanoseconds");
            }
            var observed = readInventory(inventory);
            var id = UUID.fromString(text(root, "policyId"));
            if (!id.toString().equals(text(root, "policyId"))) {
                throw new IllegalArgumentException("Noncanonical CDC watermark policy ID");
            }
            return new CdcWatermarkPolicy(id, Duration.ofSeconds(integral(delay, "seconds"), nanos), observed);
        } catch (JsonProcessingException failure) {
            throw new IllegalArgumentException("Malformed CDC watermark policy", failure);
        }
    }

    private static CdcSourceInventory readInventory(JsonNode inventory) {
        var extents = new ArrayList<CdcSourceInventory.PartitionExtent>();
        for (var node : inventory.path("partitions")) {
            if (!node.isObject() || node.size() != 4) {
                throw new IllegalArgumentException("Invalid CDC source inventory extent");
            }
            extents.add(new CdcSourceInventory.PartitionExtent(text(node, "topic"),
                    Math.toIntExact(integral(node, "partition")), integral(node, "beginOffset"),
                    integral(node, "endOffset")));
        }
        var observed = new CdcSourceInventory(text(inventory, "provider"), text(inventory, "incarnation"), extents);
        if (!observed.partitions().equals(extents)) {
            throw new IllegalArgumentException("Noncanonical CDC source inventory ordering");
        }
        return observed;
    }

    private static String text(JsonNode node, String key) {
        if (!node.path(key).isTextual()) {
            throw new IllegalArgumentException("CDC watermark policy requires text " + key);
        }
        return node.path(key).asText();
    }

    private static long integral(JsonNode node, String key) {
        var value = node.path(key);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException("CDC watermark policy requires integral " + key);
        }
        return value.asLong();
    }
}
