package org.pangrova.planner.incrementalquery;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.SnapshotRange;

/**
 * Carries trusted append-only snapshot ranges into the authenticated session planner.
 *
 * <p>Ranges are derived by the coordinator from parsed SQL or from the
 * materialization kernel's refresh plan. Client session properties using
 * this prefix are removed at admission.</p>
 */
public final class PlanningIncrementalSelectors {

    /** Caller-supplied properties with this prefix must be removed at admission. */
    public static final String PROPERTY_PREFIX = "pangrova.source_incremental.";

    private PlanningIncrementalSelectors() {
    }

    /** Binds coordinator-selected ranges, replacing any value previously present. */
    public static ConnectorSession bind(ConnectorSession session, Map<String, SnapshotRange> ranges) {
        var properties = new LinkedHashMap<>(session.getProperties());
        properties.keySet().removeIf(key -> key.startsWith(PROPERTY_PREFIX));
        ranges.forEach((table, range) -> {
            if (table == null || table.isBlank() || range == null) {
                throw new IllegalArgumentException("Resolved incremental range selector is invalid");
            }
            String normalized = table.toLowerCase(Locale.ROOT);
            if (normalized.startsWith(PROPERTY_PREFIX)) {
                throw new IllegalArgumentException(
                        "Incremental range selector must be an unqualified table key: " + table);
            }
            String previous = properties.putIfAbsent(PROPERTY_PREFIX + normalized, range.encode());
            if (previous != null && !previous.equals(range.encode())) {
                throw new IllegalArgumentException("Conflicting incremental ranges for " + table);
            }
        });
        return new SelectedSession(session.getUser(), session.getCatalog(), session.getSchema(),
                Map.copyOf(properties), session.getQueryAuthority());
    }

    private record SelectedSession(String user, Optional<String> catalog, Optional<String> schema,
            Map<String, String> properties,
            Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> queryAuthority)
            implements ConnectorSession {
        @Override
        public String getUser() {
            return user;
        }

        @Override
        public Optional<String> getCatalog() {
            return catalog;
        }

        @Override
        public Optional<String> getSchema() {
            return schema;
        }

        @Override
        public Map<String, String> getProperties() {
            return properties;
        }

        @Override
        public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return queryAuthority;
        }
    }
}
