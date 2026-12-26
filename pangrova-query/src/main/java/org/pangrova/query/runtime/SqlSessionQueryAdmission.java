package org.pangrova.query.runtime;

import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.SqlSessionRevisionReader;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;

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
            Optional<ForegroundAuthenticationProof> foregroundProof, String sql) {
        if (!enabled()) throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        var request = scopedAcceptance(rawRequest, query.tenantId(), selection);
        var existing = retainedAcceptance(query, request, sql);
        if (existing.isPresent()) return new Result(query, request, existing);
        try {
            var admitted = query.withSqlSessionAdmission(SqlSessionAdmission.freeze(store, query, selection,
                    foregroundProof, rawRequest.requestFingerprint(), request.requestFingerprint()));
            return new Result(admitted, request, Optional.empty());
        } catch (SqlSessionException unavailable) {
            // Another matching acceptance may have committed before a later SET advanced the head.
            existing = retainedAcceptance(query, request, sql);
            if (existing.isPresent()) return new Result(query, request, existing);
            throw unavailable;
        }
    }

    private static QueryAcceptanceRequest scopedAcceptance(QueryAcceptanceRequest request, String tenantId,
            SqlSessionState.Selection selection) {
        var owner = new SqlSessionState.Owner(tenantId, request.principal());
        String fingerprint = Sha256Digests.sha256Hex("pangrova-sql-session-v1\0" + owner.tenantId() + "\0"
                + selection.sessionId() + "\0" + selection.revision() + "\0" + request.requestFingerprint());
        return new QueryAcceptanceRequest(request.principal(), request.idempotencyKeyDigest(), fingerprint,
                request.ownerEndpoint(), request.explicitKey());
    }

    private Optional<QueryAcceptance> retainedAcceptance(QuerySession query,
            QueryAcceptanceRequest request, String sql) {
        if (!request.explicitKey()) return Optional.empty();
        var existing = journal.findAcceptance(query, request, sql);
        if (existing.isPresent() && !existing.orElseThrow().requestFingerprint().equals(request.requestFingerprint())) {
            throw new IdempotencyConflictException();
        }
        return existing;
    }

    record Result(QuerySession session, QueryAcceptanceRequest acceptance, Optional<QueryAcceptance> replay) {}
}
