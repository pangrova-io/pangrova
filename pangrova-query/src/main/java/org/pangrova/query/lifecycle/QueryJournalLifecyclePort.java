package org.pangrova.query.lifecycle;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;

import java.util.Optional;
import java.util.function.Predicate;

/** Query lifecycle facts recorded into the sole configured state journal. */
public interface QueryJournalLifecyclePort extends QueryStateJournalPort {

    /** A recovered result owns only its terminal event. It cannot publish a fresh admission. */
    interface JoinedReadJournal {
        void bindJoinedTerminal(QueryStateMachine state, QueryAcceptanceRequest request, String tenant);
    }

    /** Recover a signed receipt under the authenticated caller's current tenant claim. */
    default Optional<ReceiptRecovery> recoverReceipt(String queryId, String principal, String ticket,
            String tenantClaim) {
        return recoverReceipt(queryId, principal, ticket);
    }

    /** Fences server-authored statements before their first control-plane side effect. */
    boolean reserveCoordinatorStatement(QueryStateMachine state);

    void queued(String queryId, String sql, QuerySession session, QueryStateMachine state, ExecutionAnchor anchor);

    /** A service-authored manual SQL child. The parent remains the sole durable journal admission. */
    interface ManualQualityRead {
        ExecutionAnchor parent();

        /** Compare the rendered SQL and authenticated session before reserving the child. */
        void requireOriginal(String queryId, String sql, QuerySession session);
    }

    /** Immutable expected maintenance lease owner for scheduled quality admission. */
    record ScheduledQualityTerm(String holder, long epoch) {
        public ScheduledQualityTerm {
            if (holder == null || holder.isBlank() || epoch <= 0) {
                throw new IllegalArgumentException(
                        "Scheduled quality requires its current maintenance holder and term");
            }
        }
    }

    /** The scheduler owns this evidence. The term alone is never proof of the submitted query. */
    /** Only internal typed workflows may request a sessionless maintenance execution. */
    interface InternalScheduledQuery { }

    interface ScheduledMaterializationRefresh extends InternalScheduledQuery,
            org.pangrova.query.api.session.StatementAuthorityBinding { }

    interface ScheduledQualityRead extends InternalScheduledQuery {
        ScheduledQualityTerm term();
    }

    /** Compare the original SQL only in memory. Persist the reporting form from state. */
    default void queuedScheduledQuality(String queryId, String originalSql, QuerySession session,
            QueryStateMachine state, ExecutionAnchor anchor, ScheduledQualityRead read) {
        throw new UnsupportedOperationException("No durable scheduled quality admission");
    }

    default void queuedScheduledMaterialization(String queryId, String originalSql, QuerySession session,
            QueryStateMachine state, ExecutionAnchor anchor, ScheduledMaterializationRefresh refresh) {
        throw new UnsupportedOperationException("No durable scheduled materialization admission");
    }

    QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor);

    /** One tenant-scoped ordinary HTTP request, bound before admission and used through replay. */
    interface OrdinaryAdmission {
        QueryAcceptanceRequest request();

        /** Present only if the selected authority binds the receipt to this authenticated tenant. */
        default Optional<String> verifiedTenantId() {
            return Optional.empty();
        }

        Optional<QueryAcceptance> retained();

        /** Bind the submitted FILE grant only to the newly accepted original operation. */
        default QueryAcceptanceAdmission acceptFile(QueryStateMachine state, ExecutionAnchor anchor,
                long retentionMs, Optional<VerifiedTenant> tenant, QuerySession.RetainedFileAuthority file) {
            throw new SecurityException("The journal cannot issue a retained FILE grant");
        }

        /** Recheck the original membership after any final receipt read and before a fresh write. */
        QueryAcceptanceAdmission accept(QueryStateMachine state, ExecutionAnchor anchor,
                long retentionMs, Optional<VerifiedTenant> tenant);
    }

    /** The selected journal owns the request scope and its authoritative receipt lookup. */
    default OrdinaryAdmission prepareOrdinary(QuerySession session, QueryAcceptanceRequest request,
            Optional<ForegroundAuthenticationProof> proof, boolean recoverable) {
        return new OrdinaryAdmission() {
            @Override
            public QueryAcceptanceRequest request() {
                return request;
            }

            @Override
            public Optional<QueryAcceptance> retained() {
                return request.explicitKey()
                        ? findAcceptance(request.principal(), request.idempotencyKeyDigest())
                        : Optional.empty();
            }

            @Override
            public QueryAcceptanceAdmission accept(QueryStateMachine state, ExecutionAnchor anchor,
                    long retentionMs, Optional<VerifiedTenant> tenant) {
                tenant.ifPresent(VerifiedTenant::requireCurrent);
                return recoverable
                        ? acceptRecoverableRead(session.queryId(), state.getSql(), session, state, request,
                                retentionMs, anchor)
                        : QueryJournalLifecyclePort.this.accept(session.queryId(), state.getSql(), session, state,
                                request, retentionMs, anchor);
            }
        };
    }

    /**
     * A selected SQL session may need the original statement for the assignment commitment.
     * Journal storage and diagnostics only receive the reporting form held by the state machine.
     */
    default QueryAcceptanceAdmission acceptSession(String queryId, String originalSql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor, VerifiedTenant tenant) {
        tenant.requireCurrent();
        return accept(queryId, state.getSql(), session, state, request, retentionMs, anchor);
    }

    /** Same durable admission, with a checkpoint permit only for the qualified original HTTP owner. */
    default QueryAcceptanceAdmission acceptRecoverableRead(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor) {
        return accept(queryId, sql, session, state, request, retentionMs, anchor);
    }

    Optional<QueryAcceptance> findAcceptance(String principal, String idempotencyKeyDigest);

    /**
     * Finds the exact retained acceptance for this request and statement. Meta
     * mode resolves it from the authoritative retained QueryJournal record;
     * local projections keep their existing lookup behavior.
     */
    default Optional<QueryAcceptance> findSessionAcceptance(SqlSessionAdmission.Request original,
            QuerySession session, QueryAcceptanceRequest request, String sql) {
        if (!request.explicitKey()) {
            return Optional.empty();
        }
        return findAcceptance(request.principal(), request.idempotencyKeyDigest());
    }

    void purgeExpiredAcceptances();

    void terminal(QueryTerminalCleanup.Context context);

    Optional<QueryState> lookup(String queryId);

    Optional<QueryState> lookupForPrincipal(String queryId, String principal, String tenantClaim);

    void setOwner(String owner);

    Optional<Predicate<ExecutionAnchor>> durableRetirement();

    void purgeLocal(String queryId, QueryStateMachine state);

    boolean hasLatestEvent(String queryId);
}
