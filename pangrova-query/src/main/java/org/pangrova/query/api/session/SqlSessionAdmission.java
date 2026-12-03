package org.pangrova.query.api.session;

import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.common.api.annotation.Experimental;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Frozen session defaults for one query. Later SET or close cannot alter an admitted query. */
@Experimental
public record SqlSessionAdmission(String queryId, SqlSessionState state, Map<String, String> effectiveProperties) {
    public SqlSessionAdmission {
        if (queryId == null || queryId.isBlank()) throw new IllegalArgumentException("SQL admission requires a query");
        Objects.requireNonNull(state, "session state");
        effectiveProperties = Map.copyOf(SqlSessionProperties.copy(effectiveProperties));
    }

    /** Resolve the owner from the authenticated, tenant-resolved query, never from request properties. */
    public static SqlSessionAdmission freeze(SqlSessionRevisionReader store, QuerySession query,
            SqlSessionState.Selection selection) {
        Objects.requireNonNull(store, "session authority");
        Objects.requireNonNull(query, "query");
        var owner = owner(query);
        if (query.queryAuthority().isPresent() || query.internalMaterializationExecution()
                || query.snapshotReadFence().isPresent() || query.stageImportWrite().isPresent()
                || !query.sourceSnapshots().isEmpty() || !query.sourceIncrementalRanges().isEmpty()) {
            throw new IllegalArgumentException("SQL client session requires an ordinary unadmitted query");
        }
        var state = store.current(owner, selection);
        if (!state.owner().equals(owner) || !state.selection().equals(selection)) {
            throw new IllegalStateException("SQL session authority returned another revision");
        }
        Map<String, String> effective = new HashMap<>(state.properties());
        effective.putAll(SqlSessionProperties.copy(query.sessionProperties()));
        return new SqlSessionAdmission(query.queryId(), state, effective);
    }

    public void requireQuery(QuerySession query) {
        requireContext(query.queryId(), query.tenantId(),
                query.userIdentity() == null ? null : query.userIdentity().principal(), query.sessionProperties());
    }

    void requireContext(String actualQueryId, String tenant, String principal, Map<String, String> properties) {
        if (!queryId.equals(actualQueryId) || !state.owner().tenantId().equals(tenant)
                || !state.owner().principal().equals(principal)) {
            throw new IllegalStateException("SQL session admission belongs to a different query");
        }
        var selected = new HashMap<String, String>();
        properties.forEach((key, value) -> {
            if (SqlSessionProperties.isDurable(key)) selected.put(key, value);
        });
        if (!effectiveProperties.equals(selected)) {
            throw new IllegalStateException("Frozen SQL session properties cannot be replaced");
        }
    }

    private static SqlSessionState.Owner owner(QuerySession query) {
        if (query.userIdentity() == null) throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        return new SqlSessionState.Owner(query.tenantId(), query.userIdentity().principal());
    }
}
