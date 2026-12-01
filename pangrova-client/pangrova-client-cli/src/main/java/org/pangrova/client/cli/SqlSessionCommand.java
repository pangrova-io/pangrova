package org.pangrova.client.cli;

import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;

import java.time.DateTimeException;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.IllformedLocaleException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/** Explicit lifecycle operations; never select a revision or submit SQL implicitly. */
sealed interface SqlSessionCommand {
    long MIN_LIFETIME_MS = 1_000;
    long MAX_LIFETIME_MS = 86_400_000;
    int MAX_PROPERTY_CHARS = 256;

    Object execute(PangrovaRestClient client);

    static SqlSessionCommand parse(Map<String, String> params) {
        String action = params.get("--sql-session-action");
        if (action == null) {
            for (String option : List.of("--sql-session-lifetime-ms", "--query-id", "--timezone", "--locale")) {
                if (params.containsKey(option)) {
                    throw new IllegalArgumentException(option + " requires --sql-session-action");
                }
            }
            return null;
        }
        if (!List.of("open", "head", "receipt", "close").contains(action)) {
            throw new IllegalArgumentException("Unknown SQL session action");
        }
        // Lifecycle is one standalone REST operation, not a batch or an interactive selection.
        reject(params, "--file", "--output", "--execution-receipt", "--sql-session-revision", "--query-timeout",
                "--result-tls-root-ca", "--result-tls-certificate-chain", "--result-tls-private-key");
        if ("open".equals(action)) {
            reject(params, "--sql-session-id", "--query-id");
            return new Open(new SqlSessionOpenRequest(defaults(params), lifetime(params)),
                    SqlSessionIdempotencyKeys.requireValid(required(params, "--idempotency-key")));
        }
        reject(params, "--idempotency-key", "--sql-session-lifetime-ms", "--catalog", "--schema",
                "--timezone", "--locale");
        UUID sessionId = uuid(required(params, "--sql-session-id"));
        return switch (action) {
            case "head" -> {
                reject(params, "--query-id");
                yield new Head(sessionId);
            }
            case "receipt" -> new Receipt(sessionId, uuid(required(params, "--query-id")));
            case "close" -> {
                reject(params, "--query-id");
                yield new Close(sessionId);
            }
            default -> throw new IllegalArgumentException("Unknown SQL session action");
        };
    }

    private static void reject(Map<String, String> params, String... options) {
        for (String option : options) {
            if (params.containsKey(option)) {
                throw new IllegalArgumentException("SQL session command does not accept " + option);
            }
        }
    }

    private static String required(Map<String, String> params, String option) {
        String value = params.get(option);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("SQL session command requires " + option);
        }
        return value;
    }

    private static UUID uuid(String text) {
        UUID id = UUID.fromString(text);
        if (!id.toString().equals(text)) {
            throw new IllegalArgumentException("SQL session command requires canonical UUIDs");
        }
        return id;
    }

    private static long lifetime(Map<String, String> params) {
        String value = required(params, "--sql-session-lifetime-ms");
        if (!value.matches("[1-9][0-9]*")) {
            throw new IllegalArgumentException("Invalid SQL session lifetime");
        }
        long milliseconds = Long.parseLong(value);
        if (milliseconds < MIN_LIFETIME_MS || milliseconds > MAX_LIFETIME_MS) {
            throw new IllegalArgumentException("Invalid SQL session lifetime");
        }
        return milliseconds;
    }

    private static Map<String, String> defaults(Map<String, String> params) {
        var defaults = new HashMap<String, String>();
        for (String property : List.of("catalog", "schema", "timezone", "locale")) {
            String value = params.get("--" + property);
            if (value == null) continue;
            if (value.isBlank() || value.length() > MAX_PROPERTY_CHARS
                    || value.codePoints().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("Invalid SQL session default: " + property);
            }
            try {
                switch (property) {
                    case "timezone" -> ZoneId.of(value);
                    case "locale" -> new Locale.Builder().setLanguageTag(value).build();
                    default -> { }
                }
            } catch (DateTimeException | IllformedLocaleException failure) {
                throw new IllegalArgumentException("Invalid SQL session default: " + property);
            }
            defaults.put(property, value);
        }
        return Map.copyOf(defaults);
    }

    record Open(SqlSessionOpenRequest request, String idempotencyKey) implements SqlSessionCommand {
        @Override
        public SqlSessionRevisionResponse execute(PangrovaRestClient client) {
            return client.openSqlSession(request, idempotencyKey);
        }
    }

    record Head(UUID sessionId) implements SqlSessionCommand {
        @Override
        public SqlSessionRevisionResponse execute(PangrovaRestClient client) {
            return client.getSqlSession(sessionId);
        }
    }

    record Receipt(UUID sessionId, UUID queryId) implements SqlSessionCommand {
        @Override
        public SqlSessionRevisionResponse execute(PangrovaRestClient client) {
            return client.getSqlSessionReceipt(sessionId, queryId);
        }
    }

    record Close(UUID sessionId) implements SqlSessionCommand {
        @Override
        public Map<String, Object> execute(PangrovaRestClient client) {
            client.closeSqlSession(sessionId);
            return Map.of("session_id", sessionId.toString(), "closed", true);
        }
    }
}
