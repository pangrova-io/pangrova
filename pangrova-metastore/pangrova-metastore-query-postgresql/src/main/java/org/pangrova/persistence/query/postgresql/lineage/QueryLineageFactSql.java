package org.pangrova.persistence.query.postgresql.lineage;

import org.pangrova.persistence.query.postgresql.exception.LineagePayloadConflictException;

import org.pangrova.governance.api.enums.LineageEventType;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.query.api.lineage.QueryLineageFact;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;
import java.util.regex.Pattern;

/** Exact typed reconciliation used by both the query journal transaction and the outbox producer. */
public final class QueryLineageFactSql {
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(QueryLineageFact.class)
            .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES);
    private static final ObjectReader SHAPE = JsonMapperFactory.reader()
            .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Pattern LEGACY_EXTERNAL_MEDIA = Pattern.compile(
            "external-media-v1:([0-9a-f]{64}):([0-9a-f]{64}):([0-9a-f]{64})");
    private static final ObjectWriter WRITER = JsonMapperFactory.writer().forType(QueryLineageFact.class);

    private QueryLineageFactSql() { }

    /** Encodes a frozen lineage fact as the exact JSON payload stored in the outbox. */
    public static String encode(QueryLineageFact fact) throws SQLException {
        try {
            return WRITER.writeValueAsString(fact);
        } catch (JsonProcessingException failure) {
            throw new SQLException("Cannot encode frozen lineage fact", failure);
        }
    }

    /** Decodes the durable outbox payload, rejecting unknown or missing fields. */
    public static QueryLineageFact decode(String payload) throws SQLException {
        try {
            JsonNode document = SHAPE.readTree(payload);
            var lineage = document.path("lineage");
            for (var input : lineage.path("inputs")) {
                acceptHistoricalReadReceipt(input, true);
            }
            for (var output : lineage.path("outputs")) {
                acceptHistoricalReadReceipt(output, false);
            }
            return READER.readValue(document);
        } catch (IOException failure) {
            throw new SQLException("Invalid durable lineage fact", failure);
        }
    }

    private static void acceptHistoricalReadReceipt(JsonNode node, boolean input) throws SQLException {
        if (!(node instanceof ObjectNode dataset)) {
            return;
        }
        var current = dataset.get("inputReadReceipt");
        if (current != null) {
            if (!current.isNull() && (!current.isObject() || !current.path("mediaRootSha256").isTextual()
                    || !current.path("orderedSlicesSha256").isTextual())) {
                throw new SQLException("Invalid durable lineage input receipt");
            }
            return;
        }
        dataset.putNull("inputReadReceipt");
        if (input && dataset.get("sourceSnapshot") instanceof ObjectNode snapshot
                && snapshot.path("connectorId").isNull() && snapshot.path("identity").isTextual()) {
            var legacy = LEGACY_EXTERNAL_MEDIA.matcher(snapshot.path("identity").textValue());
            if (legacy.matches()) {
                snapshot.put("identity", legacy.group(1));
                dataset.putObject("inputReadReceipt").put("mediaRootSha256", legacy.group(2))
                        .put("orderedSlicesSha256", legacy.group(3));
            }
        }
    }

    /** A stored fact must agree with every physical identity and ordering field used to select it. */
    static QueryLineageFact readRow(ResultSet row) throws SQLException {
        var fact = decode(row.getString("payload"));
        if (!fact.namespace().equals(row.getString("namespace")) || !fact.queryId().equals(row.getString("query_id"))
                || !category(fact).equals(row.getString("category"))
                || !fact.eventId().equals(row.getObject("event_id", UUID.class))
                || fact.timestampMs() != row.getLong("created_at_ms")) {
            throw new SQLException("Durable lineage row identity differs from its frozen payload");
        }
        return fact;
    }

    private static String category(QueryLineageFact fact) {
        return fact.phase() == LineageEventType.START ? "START" : "TERMINAL";
    }

    /** Caller owns the transaction, including rollback and final commit. */
    public static void append(Connection connection, QueryLineageFact fact) throws SQLException {
        String payload = encode(fact);
        try (PreparedStatement insert = connection.prepareStatement("""
                INSERT INTO query_lineage_outbox
                    (event_id, namespace, query_id, category, payload, created_at_ms)
                VALUES (?, ?, ?, ?, ?::jsonb, ?) ON CONFLICT (event_id) DO NOTHING
                """)) {
            insert.setObject(1, fact.eventId());
            insert.setString(2, fact.namespace());
            insert.setString(3, fact.queryId());
            insert.setString(4, category(fact));
            insert.setString(5, payload);
            insert.setLong(6, fact.timestampMs());
            if (insert.executeUpdate() == 1) {
                return;
            }
        }
        try (PreparedStatement select = connection.prepareStatement("""
                SELECT namespace, query_id, category, event_id, created_at_ms, payload::text AS payload
                FROM query_lineage_outbox WHERE event_id = ?
                """)) {
            select.setObject(1, fact.eventId());
            try (ResultSet rows = select.executeQuery()) {
                if (!rows.next() || !fact.equals(readRow(rows)) || rows.next()) {
                    throw new LineagePayloadConflictException(fact.eventId());
                }
            }
        }
    }

}
