package org.pangrova.persistence.query.postgresql.transaction;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.common.cdc.CdcWatermarkPolicyJson;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;

import java.sql.SQLException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Optional;

/** Canonical journal/compact-receipt encoding for CDC source evidence, not a Worker wire protocol. */
final class CdcSourceJson {

    private static final ObjectMapper JSON = new ObjectMapper();

    private CdcSourceJson() {}

    static CdcSourceCommitIdentity decode(String streamId, String sourceEpoch, String rangesJson, String evidenceJson,
            String policyJson, String physicalProvider, String physicalIncarnation)
            throws SQLException {
        try {
            var root = JSON.readTree(rangesJson);
            if (root == null || !root.isArray() || root.isEmpty()) {
                throw new SQLException("CDC source identity has no offset ranges");
            }
            var ranges = new ArrayList<CdcSourceCommitIdentity.OffsetRange>();
            for (var node : root) {
                ranges.add(readRange(node));
            }
            var evidence = evidenceJson == null ? Optional.<CdcCommitEventTimeEvidence>empty()
                    : Optional.of(readEvidence(JSON.readTree(evidenceJson)));
            var policy = policyJson == null ? Optional.<CdcWatermarkPolicy>empty()
                    : Optional.of(CdcWatermarkPolicyJson.decode(policyJson));
            if ((physicalProvider == null) != (physicalIncarnation == null)) {
                throw new SQLException("CDC source identity has incomplete physical evidence");
            }
            var physical = physicalProvider == null ? Optional.<CdcSourceIncarnation>empty()
                    : Optional.of(new CdcSourceIncarnation(physicalProvider, physicalIncarnation));
            var source = new CdcSourceCommitIdentity(streamId, sourceEpoch, ranges, evidence, policy, physical);
            if (evidence.isPresent() && !source.ranges().equals(ranges)) {
                throw new SQLException("CDC event-time evidence has noncanonical original ranges");
            }
            return source;
        } catch (JsonProcessingException | IllegalArgumentException | DateTimeException failure) {
            throw new SQLException("CDC source evidence is not canonical", failure);
        }
    }

    private static CdcSourceCommitIdentity.OffsetRange readRange(JsonNode node) throws SQLException {
        if (!node.isObject() || node.size() != 4 || !node.path("topic").isTextual()
                || !node.path("partition").isIntegralNumber() || !node.path("partition").canConvertToInt()) {
            throw new SQLException("CDC source identity has an invalid offset range");
        }
        return new CdcSourceCommitIdentity.OffsetRange(node.path("topic").asText(), node.path("partition").asInt(),
                readLong(node, "startOffset"), readLong(node, "endOffset"));
    }

    private static CdcCommitEventTimeEvidence readEvidence(JsonNode root) throws SQLException {
        if (root == null || !root.isObject() || root.size() != 3 || readLong(root, "version") != 1
                || !root.path("sourceFormat").isTextual() || !root.path("ranges").isArray()) {
            throw new SQLException("Invalid CDC event-time evidence");
        }
        var ranges = new ArrayList<CdcCommitEventTimeEvidence.RangeEvidence>();
        for (var node : root.path("ranges")) {
            if (!node.isObject() || node.size() != 7 || !node.has("earliest") || !node.has("latest")) {
                throw new SQLException("Invalid CDC range event-time evidence");
            }
            ranges.add(new CdcCommitEventTimeEvidence.RangeEvidence(readRange(node.path("range")),
                    readLong(node, "consumedRecords"), readLong(node, "controlRecords"),
                    readLong(node, "decodedEnvelopes"), readLong(node, "missingEventTimes"),
                    readInstant(node.path("earliest")), readInstant(node.path("latest"))));
        }
        var evidence = new CdcCommitEventTimeEvidence(root.path("sourceFormat").asText(), ranges);
        if (!evidence.ranges().equals(ranges)) {
            throw new SQLException("CDC event-time evidence has noncanonical range ordering");
        }
        return evidence;
    }

    private static long readLong(JsonNode node, String field) throws SQLException {
        var value = node.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new SQLException("CDC source evidence requires an integral " + field);
        }
        return value.asLong();
    }

    private static Optional<Instant> readInstant(JsonNode node) throws SQLException {
        if (node.isNull()) {
            return Optional.empty();
        }
        if (!node.isObject() || node.size() != 2) {
            throw new SQLException("Invalid CDC event-time instant");
        }
        long nanos = readLong(node, "nanos");
        if (!ChronoField.NANO_OF_SECOND.range().isValidValue(nanos)) {
            throw new SQLException("CDC event-time nanoseconds out of bounds");
        }
        return Optional.of(Instant.ofEpochSecond(readLong(node, "seconds"), nanos));
    }

    static String encodeRanges(CdcSourceCommitIdentity source) {
        var ranges = JSON.createArrayNode();
        for (var range : source.ranges()) {
            writeRange(ranges.addObject(), range);
        }
        return encode(ranges);
    }

    static String encodeEvidence(CdcCommitEventTimeEvidence evidence) {
        var root = JSON.createObjectNode();
        root.put("version", 1);
        root.put("sourceFormat", evidence.sourceFormat());
        var ranges = root.putArray("ranges");
        for (var observed : evidence.ranges()) {
            var node = ranges.addObject();
            writeRange(node.putObject("range"), observed.range());
            node.put("consumedRecords", observed.consumedRecords());
            node.put("controlRecords", observed.controlRecords());
            node.put("decodedEnvelopes", observed.decodedEnvelopes());
            node.put("missingEventTimes", observed.missingEventTimes());
            writeInstant(node, "earliest", observed.earliest());
            writeInstant(node, "latest", observed.latest());
        }
        return encode(root);
    }

    private static void writeRange(ObjectNode node, CdcSourceCommitIdentity.OffsetRange range) {
        node.put("topic", range.topic());
        node.put("partition", range.partition());
        node.put("startOffset", range.startOffset());
        node.put("endOffset", range.endOffset());
    }

    private static void writeInstant(ObjectNode node, String field, Optional<Instant> instant) {
        if (instant.isEmpty()) {
            node.putNull(field);
        } else {
            var point = node.putObject(field);
            point.put("seconds", instant.orElseThrow().getEpochSecond());
            point.put("nanos", instant.orElseThrow().getNano());
        }
    }

    private static String encode(JsonNode node) {
        try {
            return JSON.writeValueAsString(node);
        } catch (JsonProcessingException impossible) {
            throw new IllegalStateException("Unexpected in-memory CDC source encoding failure", impossible);
        }
    }
}
