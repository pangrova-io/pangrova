package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.rest.responses.CommitTableResponse;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonToken;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.UUID;

/** Paimon 1.4.1 REST commit adapter for an exclusive catalog. Never prepares writes or authenticates callers. */
@Internal
public final class PaimonCatalogCommitHandler {
    private static final int MAX_DEPTH = 32;
    private static final int MAX_TOKENS = 131072;
    private static final int MAX_SCALAR = 32768;

    /** Must be bound to an independently authenticated, currently fenced execution by the owning host. */
    @FunctionalInterface public interface Publisher {
        boolean publish(PaimonCatalogCommit received);
    }

    private PaimonCatalogCommitHandler() {}

    /** Unregistered by default. Transport owns and closes the request stream. No storage or cloud SDK is involved. */
    public static CommitTableResponse commit(String database, String objectName, InputStream body, Publisher publisher)
            throws IOException {
        Objects.requireNonNull(publisher);
        var id = new Identifier(database, objectName);
        if (!id.getObjectName().equals(id.getTableName()) || id.getSystemTableName() != null
                || !"main".equals(id.getBranchNameOrDefault())) {
            throw new IllegalArgumentException("Only the canonical main-branch table name is supported");
        }
        var request = decode(body);
        UUID table = UUID.fromString(request.getTableId());
        if (!table.toString().equals(request.getTableId())) {
            throw new IllegalArgumentException("Noncanonical table UUID");
        }
        var snapshot = Objects.requireNonNull(request.getSnapshot(), "Missing Paimon snapshot");
        var received = new PaimonCatalogCommit(database, id.getTableName(), id.getBranchNameOrDefault(), table,
                snapshot.commitUser(), PaimonSnapshotCommitPolicy.requestDigest(request));
        return new CommitTableResponse(publisher.publish(received));
    }

    private static CommitTableRequest decode(InputStream input) throws IOException {
        byte[] raw = input.readNBytes(PaimonCatalogProposal.MAX_WIRE_BYTES + 1);
        if (raw.length == 0 || raw.length > PaimonCatalogProposal.MAX_WIRE_BYTES) {
            throw new IllegalArgumentException("Paimon request is empty or exceeds its byte budget");
        }
        var mapper = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE;
        try (var parser = mapper.getFactory().createParser(raw)) {
            checkTokens(parser.enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION));
        }
        JsonNode tree = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(raw);
        var request = mapper.treeToValue(tree, CommitTableRequest.class);
        // The SDK can ignore unknown or coerced fields. Reject any value its typed codec cannot reproduce.
        if (!tree.equals(mapper.readTree(mapper.writeValueAsBytes(request)))) {
            throw new IllegalArgumentException("Unrecognized or noncanonical Paimon SDK request fields");
        }
        return request;
    }

    private static void checkTokens(JsonParser parser) throws IOException {
        int depth = 0;
        int count = 0;
        JsonToken token;
        while ((token = parser.nextToken()) != null) {
            if (token.isStructStart()) depth++;
            if (token.isStructEnd()) depth--;
            boolean oversized = (token.isNumeric() && parser.getTextLength() > 32)
                    || ((token == JsonToken.FIELD_NAME || token == JsonToken.VALUE_STRING)
                            && parser.getTextLength() > MAX_SCALAR);
            if (++count > MAX_TOKENS || depth > MAX_DEPTH || oversized) {
                throw new IllegalArgumentException("Paimon request exceeds its structural budget");
            }
        }
    }
}
