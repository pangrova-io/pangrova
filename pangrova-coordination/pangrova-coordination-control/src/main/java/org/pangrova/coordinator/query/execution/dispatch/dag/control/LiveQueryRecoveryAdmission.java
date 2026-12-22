package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.session.JournalSessionPayload;

import java.util.Objects;

/** Matches freshly authenticated retry identity to an immutable original acceptance. Does not grant dispatch. */
final class LiveQueryRecoveryAdmission {
    private final String queryId;
    private final String tenant;
    private final String requestFingerprint;

    private LiveQueryRecoveryAdmission(String queryId, String tenant, String requestFingerprint) {
        this.queryId = queryId;
        this.tenant = tenant;
        this.requestFingerprint = requestFingerprint;
    }

    String queryId() { return queryId; }

    String tenant() { return tenant; }

    String requestFingerprint() { return requestFingerprint; }

    static LiveQueryRecoveryAdmission fromAuthorizedObservation(
            org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry fresh, String queryId) {
        var accepted = fresh.original();
        var request = fresh.request();
        var session = fresh.session();
        if (session == null || session.userIdentity() == null
                || session.tenantId() == null || session.tenantId().isBlank()
                || !request.explicitKey() || session.sqlSessionAdmission().isPresent()
                || !queryId.equals(accepted.receipt().queryId()) || !queryId.equals(session.queryId())
                || !request.principal().equals(session.userIdentity().principal())
                || !request.principal().equals(accepted.principal())
                || !request.idempotencyKeyDigest().equals(accepted.idempotencyKeyDigest())
                || !request.requestFingerprint().equals(accepted.requestFingerprint())) {
            throw mismatch();
        }
        return new LiveQueryRecoveryAdmission(queryId, session.tenantId(), request.requestFingerprint());
    }

    static LiveQueryRecoveryAdmission require(String tenant, QueryAcceptanceRequest fresh, QueryStateEvent original) {
        Objects.requireNonNull(fresh);
        Objects.requireNonNull(original);
        var accepted = original.acceptance();
        if (tenant == null || tenant.isBlank() || !fresh.explicitKey() || accepted == null
                || !"QUEUED".equals(original.state())
                || !fresh.principal().equals(accepted.principal())
                || !fresh.idempotencyKeyDigest().equals(accepted.idempotencyKeyDigest())
                || !fresh.requestFingerprint().equals(accepted.requestFingerprint())
                || !JournalSessionPayload.matchesAdmittedSubject(original.queryId(), tenant, fresh.principal(),
                        original.sessionJson())) {
            throw mismatch();
        }
        try {
            // Sessions have a different admission contract. Do not derive their state from a generic retry.
            if (CanonicalJsonMapper.readTree(original.sessionJson()).has("sqlSession")) throw mismatch();
        } catch (JsonProcessingException failure) {
            throw mismatch();
        }
        return new LiveQueryRecoveryAdmission(original.queryId(), tenant, fresh.requestFingerprint());
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException("Retry does not match the original ordinary query admission");
    }
}
