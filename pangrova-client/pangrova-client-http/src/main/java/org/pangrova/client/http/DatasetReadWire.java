package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.client.http.constants.HttpStatusCodes;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.util.Set;
import java.util.UUID;

/** Strict actual admission receipts, not synthetic ordinary query submissions or physical paths. */
final class DatasetReadWire {
    private static final Set<String> RANGE_FIELDS = Set.of("range", "readId", "resultEndpoint", "expiresAtEpochMs");
    private static final Set<String> SNAPSHOT_FIELDS = Set.of("manifestSha256", "readId", "resultEndpoint",
            "admissionDeadlineEpochMs");
    private static final Set<String> ENDPOINT_FIELDS = Set.of("host", "port", "ticket", "protocol");
    private static final int MAX_PORT = 65_535;
    private static final ObjectReader STATUS_READER = JsonMapperFactory.reader().forType(QueryStatusResponse.class);

    private DatasetReadWire() {}

    record Opened(ResultEndpoint endpoint, long expiresAtEpochMs) {}

    static JsonNode receipt(byte[] body) {
        try {
            var node = DatasetMetadataWire.tree(body);
            if (node == null || !node.isObject()) {
                throw DatasetMetadataWire.malformed();
            }
            return node;
        } catch (IOException | IllegalArgumentException failure) {
            throw invalid("Dataset admission receipt is malformed; its outcome is unknown");
        }
    }

    /** A canonical read ID may be released even if another returned receipt field is inconsistent. */
    static String readId(JsonNode node) {
        try {
            String id = DatasetMetadataWire.text(node.path("readId"));
            if (!UUID.fromString(id).toString().equals(id)) {
                throw DatasetMetadataWire.malformed();
            }
            return id;
        } catch (IllegalArgumentException failure) {
            throw invalid("Dataset admission lacks its exact read identity; its outcome is unknown");
        }
    }

    static Opened range(JsonNode node, DatasetRangeRequest request) {
        try {
            DatasetMetadataWire.requireFields(node, RANGE_FIELDS);
            DatasetMetadataWire.requireRangeEcho(node.get("range"), request);
            return opened(node, "expiresAtEpochMs", request.versionStatus().retentionUntilEpochMs());
        } catch (IllegalArgumentException | ArithmeticException failure) {
            throw invalid("Dataset range admission differs from the requested immutable page");
        }
    }

    static Opened snapshot(JsonNode node, DatasetVersionStatus status) {
        return snapshot(node, status.manifestSha256(), status.retentionUntilEpochMs());
    }

    static Opened snapshot(JsonNode node, String manifestSha256, long retentionUntilEpochMs) {
        try {
            DatasetMetadataWire.requireFields(node, SNAPSHOT_FIELDS);
            if (!Sha256Digests.equalSha256(manifestSha256,
                    DatasetMetadataWire.text(node.get("manifestSha256")))) {
                throw DatasetMetadataWire.malformed();
            }
            return opened(node, "admissionDeadlineEpochMs", retentionUntilEpochMs);
        } catch (IllegalArgumentException | ArithmeticException failure) {
            throw invalid("Dataset snapshot admission differs from the requested published manifest");
        }
    }

    private static Opened opened(JsonNode node, String expiryField, long retentionUntilEpochMs) {
        long expiry = DatasetMetadataWire.exactLong(node.get(expiryField));
        if (expiry <= 0 || expiry > retentionUntilEpochMs) {
            throw DatasetMetadataWire.malformed();
        }
        var endpoint = node.get("resultEndpoint");
        DatasetMetadataWire.requireFields(endpoint, ENDPOINT_FIELDS);
        String host = DatasetMetadataWire.text(endpoint.get("host"));
        String ticket = DatasetMetadataWire.text(endpoint.get("ticket"));
        long port = DatasetMetadataWire.exactLong(endpoint.get("port"));
        if (port <= 0 || port > MAX_PORT || host.chars().anyMatch(Character::isISOControl)
                || ticket.chars().anyMatch(Character::isISOControl)) {
            throw DatasetMetadataWire.malformed();
        }
        return new Opened(new ResultEndpoint(host, Math.toIntExact(port), ticket,
                DatasetMetadataWire.text(endpoint.get("protocol"))), expiry);
    }

    static QueryStatusResponse status(byte[] body) {
        try {
            var node = DatasetMetadataWire.tree(body);
            if (node == null || !node.isObject()) {
                throw DatasetMetadataWire.malformed();
            }
            return STATUS_READER.readValue(node);
        } catch (IOException | IllegalArgumentException failure) {
            throw invalid("Dataset live read status is malformed");
        }
    }

    static PangrovaProtocolException invalid(String message) {
        return new PangrovaProtocolException(ClientFailureCode.INVALID_DATASET_READ_RESPONSE.code(),
                message, HttpStatusCodes.OK);
    }

    static PangrovaClientException expired() {
        return new PangrovaClientException("DATASET_RETENTION_EXPIRED",
                "Dataset version retention or admitted read deadline has expired");
    }
}
