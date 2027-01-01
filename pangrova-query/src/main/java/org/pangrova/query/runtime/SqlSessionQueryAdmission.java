package org.pangrova.query.runtime;

import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.SqlSessionRevisionReader;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant;

import java.util.Objects;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import java.util.Optional;

/** Selects one authorized session revision before normal durable query acceptance; never owns dispatch. */
final class SqlSessionQueryAdmission {
    private final SqlSessionRevisionReader store;
    private final QueryJournalLifecyclePort journal;

    SqlSessionQueryAdmission(SqlSessionRevisionReader store, QueryJournalLifecyclePort journal) {
        this.store = store;
        this.journal = Objects.requireNonNull(journal, "query journal");
    }

    boolean enabled() {
        return store != null;
    }

    Result admit(QuerySession query, QueryAcceptanceRequest rawRequest, SqlSessionState.Selection selection,
            Optional<ForegroundAuthenticationProof> foregroundProof, String sql, VerifiedTenant tenant) {
        if (!enabled()) throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        var original = new SqlSessionAdmission.Request(query, selection, foregroundProof,
                rawRequest.requestFingerprint());
        var request = new QueryAcceptanceRequest(rawRequest.principal(), rawRequest.idempotencyKeyDigest(),
                original.scopedRequestFingerprint(), rawRequest.ownerEndpoint(), rawRequest.explicitKey());
        var existing = retainedAcceptance(original, query, request, sql);
        if (existing.isPresent()) return new Result(original, query, request, existing);
        tenant.requireQuota();
        try {
            var admitted = query.withSqlSessionAdmission(original.freeze(store));
            return new Result(original, admitted, request, Optional.empty());
        } catch (SqlSessionException unavailable) {
            // Another matching acceptance may have committed before a later SET advanced the head.
            existing = retainedAcceptance(original, query, request, sql);
            if (existing.isPresent()) return new Result(original, query, request, existing);
            throw unavailable;
        }
    }

    Optional<QueryAcceptance> retainedAcceptance(SqlSessionAdmission.Request original, QuerySession query,
            QueryAcceptanceRequest request, String sql) {
        if (!request.explicitKey()) return Optional.empty();
        var existing = journal.findSessionAcceptance(original, query, request, sql);
        if (existing.isPresent()) {
            var retained = existing.orElseThrow();
            if (!retained.principal().equals(request.principal())
                    || !retained.idempotencyKeyDigest().equals(request.idempotencyKeyDigest())
                    || !retained.requestFingerprint().equals(request.requestFingerprint())) {
                throw new IdempotencyConflictException();
            }
        }
        return existing;
    }

    record Result(SqlSessionAdmission.Request original, QuerySession session,
            QueryAcceptanceRequest acceptance, Optional<QueryAcceptance> replay) {}
}
