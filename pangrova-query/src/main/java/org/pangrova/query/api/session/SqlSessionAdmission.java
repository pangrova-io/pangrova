package org.pangrova.query.api.session;

import org.pangrova.common.client.query.SqlSessionProperties;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;

/** Frozen session defaults for one query. Later SET or close cannot alter an admitted query. */
@Experimental
public record SqlSessionAdmission(String queryId, SqlSessionState state, Map<String, String> effectiveProperties,
        Optional<ForegroundAuthenticationProof> foregroundProof, String rawRequestFingerprint,
        String scopedRequestFingerprint) {
    public SqlSessionAdmission {
        if (queryId == null || queryId.isBlank()) throw new IllegalArgumentException("SQL admission requires a query");
        Objects.requireNonNull(state, "session state");
        Objects.requireNonNull(foregroundProof, "foreground proof");
        if (rawRequestFingerprint == null || !rawRequestFingerprint.matches("[0-9a-f]{64}")
                || scopedRequestFingerprint == null || !scopedRequestFingerprint.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("SQL admission requires exact request fingerprints");
        }
        String expectedFingerprint = Sha256Digests.sha256Hex("pangrova-sql-session-v1\0"
                + state.owner().tenantId() + "\0" + state.selection().sessionId() + "\0"
                + state.selection().revision() + "\0" + rawRequestFingerprint);
        if (!expectedFingerprint.equals(scopedRequestFingerprint)) {
            throw new IllegalArgumentException(
                    "SQL admission fingerprint does not identify the exact session revision");
        }
        effectiveProperties = Map.copyOf(SqlSessionProperties.copy(effectiveProperties));
    }

    /** Resolve the owner from the authenticated, tenant-resolved query, never from request properties. */
    public static SqlSessionAdmission freeze(SqlSessionRevisionReader store, QuerySession query,
            SqlSessionState.Selection selection, Optional<ForegroundAuthenticationProof> foregroundProof,
            String rawRequestFingerprint, String scopedRequestFingerprint) {
        Objects.requireNonNull(store, "session authority");
        Objects.requireNonNull(query, "query");
        var owner = owner(query);
        if (foregroundProof.isPresent()
                && !foregroundProof.orElseThrow().identity().equals(query.userIdentity())) {
            throw new SecurityException("Foreground authentication proof belongs to another query principal");
        }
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
        var admission = new SqlSessionAdmission(query.queryId(), state, effective, foregroundProof,
                rawRequestFingerprint, scopedRequestFingerprint);
        foregroundProof.ifPresent(proof -> proof.bindAdmission(admission.foregroundBinding()));
        return admission;
    }

    /** Exact original request and resolved session identity; the configured issuer verifies provenance. */
    public ForegroundAuthenticationProof.ForegroundQueryAdmission foregroundBinding() {
        return new ForegroundAuthenticationProof.ForegroundQueryAdmission(
                new ForegroundAuthenticationProof.ForegroundQueryRequest(queryId, state.owner().principal(),
                        state.selection().sessionId(), state.selection().revision(), rawRequestFingerprint),
                state.owner().tenantId(), scopedRequestFingerprint);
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
