package org.pangrova.query.api.session;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.client.query.SqlSessionProperties;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundSessionRevision;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Frozen session defaults for one query. Later SET or close cannot alter an admitted query. */
@Experimental
@ThreadSafe
public final class SqlSessionAdmission {
    /** The original six immutable admission fields define equality, independent of execution progress. */
    private record Value(String queryId, SqlSessionState state, Map<String, String> effectiveProperties,
            Optional<ForegroundAuthenticationProof> foregroundProof, String rawRequestFingerprint,
            String scopedRequestFingerprint) {}

    private final Value value;
    private OriginalQuery acceptedQuery;

    /** Provider-owned selector for a live read, bound to the instance used to freeze the request. */
    public abstract static class OriginalQuery {
        private final SqlSessionAdmission selection;
        private final String queryId;
        private final String scopedRequestFingerprint;

        protected OriginalQuery(SqlSessionAdmission selection, String queryId, String scopedRequestFingerprint) {
            this.selection = selection;
            this.queryId = queryId;
            this.scopedRequestFingerprint = scopedRequestFingerprint;
        }
    }

    /** Freeze one exact query, its selected revision and the caller’s effective SQL defaults. */
    public SqlSessionAdmission(String queryId, SqlSessionState state, Map<String, String> effectiveProperties,
            Optional<ForegroundAuthenticationProof> foregroundProof, String rawRequestFingerprint,
            String scopedRequestFingerprint) {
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
        value = new Value(queryId, state, Map.copyOf(SqlSessionProperties.copy(effectiveProperties)),
                foregroundProof, rawRequestFingerprint, scopedRequestFingerprint);
    }

    public String queryId() { return value.queryId(); }
    public SqlSessionState state() { return value.state(); }
    public Map<String, String> effectiveProperties() { return value.effectiveProperties(); }
    public Optional<ForegroundAuthenticationProof> foregroundProof() { return value.foregroundProof(); }
    public String rawRequestFingerprint() { return value.rawRequestFingerprint(); }
    public String scopedRequestFingerprint() { return value.scopedRequestFingerprint(); }

    @Override
    public boolean equals(Object other) {
        return this == other || other instanceof SqlSessionAdmission that && value.equals(that.value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }

    /** Only execution copies sharing this admission can consume its original selector. */
    public synchronized Optional<OriginalQuery> acceptedQuery() {
        return Optional.ofNullable(acceptedQuery);
    }

    /** Bind once after journal commit. A separate admission with equal fields has a distinct lifetime. */
    public synchronized void bindAcceptedQuery(OriginalQuery original) {
        if (original.selection != this) {
            throw new IllegalArgumentException("SQL query acceptance belongs to another admission");
        }
        if (!queryId().equals(original.queryId)
                || !scopedRequestFingerprint().equals(original.scopedRequestFingerprint)) {
            throw new IllegalArgumentException("SQL query acceptance belongs to another request");
        }
        if (acceptedQuery != null) {
            throw new IllegalStateException("SQL query acceptance is already bound");
        }
        acceptedQuery = original;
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
        var state = state();
        var selected = new ForegroundSessionRevision(state.selection().sessionId(), state.selection().revision());
        return new ForegroundAuthenticationProof.ForegroundQueryAdmission(
                new ForegroundAuthenticationProof.ForegroundQueryRequest(queryId(), state.owner().principal(),
                        Optional.of(selected), rawRequestFingerprint()),
                state.owner().tenantId(), scopedRequestFingerprint());
    }

    public void requireQuery(QuerySession query) {
        requireContext(query.queryId(), query.tenantId(),
                query.userIdentity() == null ? null : query.userIdentity().principal(), query.sessionProperties());
    }

    void requireContext(String actualQueryId, String tenant, String principal, Map<String, String> properties) {
        var state = state();
        if (!queryId().equals(actualQueryId) || !state.owner().tenantId().equals(tenant)
                || !state.owner().principal().equals(principal)) {
            throw new IllegalStateException("SQL session admission belongs to a different query");
        }
        var selected = new HashMap<String, String>();
        properties.forEach((key, setting) -> {
            if (SqlSessionProperties.isDurable(key)) selected.put(key, setting);
        });
        if (!effectiveProperties().equals(selected)) {
            throw new IllegalStateException("Frozen SQL session properties cannot be replaced");
        }
    }

    private static SqlSessionState.Owner owner(QuerySession query) {
        if (query.userIdentity() == null) throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        return new SqlSessionState.Owner(query.tenantId(), query.userIdentity().principal());
    }
}
