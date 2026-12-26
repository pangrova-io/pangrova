package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

/**
 * Meta-mode query journal lifecycle: every explicitly admitted SQL session
 * query must first obtain its original SourceAuthority FreezeQuery admission
 * and QueryJournal accepted assignment from MetaServer. Remaining process
 * lifecycle facts continue through the selected local journal owner, never a
 * second acceptance authority.
 */
final class MetaQueryJournalLifecycle implements QueryJournalLifecyclePort {
    private final QueryJournalLifecyclePort local;
    private final CoordinatorMetaQueryJournalAcceptedAssignments accepted;

    MetaQueryJournalLifecycle(QueryJournalLifecyclePort local,
            CoordinatorMetaQueryJournalAcceptedAssignments accepted) {
        this.local = Objects.requireNonNull(local, "local");
        this.accepted = Objects.requireNonNull(accepted, "accepted");
    }

    @Override
    public QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor) {
        if (session.sqlSessionAdmission().isEmpty()) {
            return local.accept(queryId, sql, session, state, request, retentionMs, anchor);
        }
        var meta = accepted.accept(queryId, sql, session, request, retentionMs, anchor);
        if (!meta.newExecution()) {
            return meta;
        }
        var durable = local.accept(queryId, sql, session, state, request, retentionMs, anchor);
        if (!durable.newExecution()) {
            throw new IllegalStateException(
                    "Local query acceptance already existed after Meta accepted this exact query");
        }
        return new QueryAcceptanceAdmission(true, durable.acceptance());
    }

    @Override
    public QueryAcceptanceAdmission acceptRecoverableRead(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor) {
        if (session.sqlSessionAdmission().isEmpty()) {
            return local.acceptRecoverableRead(queryId, sql, session, state, request, retentionMs, anchor);
        }
        var meta = accepted.accept(queryId, sql, session, request, retentionMs, anchor);
        if (!meta.newExecution()) {
            return meta;
        }
        var durable = local.acceptRecoverableRead(queryId, sql, session, state, request, retentionMs, anchor);
        if (!durable.newExecution()) {
            throw new IllegalStateException(
                    "Local query acceptance already existed after Meta accepted this exact query");
        }
        return new QueryAcceptanceAdmission(true, durable.acceptance());
    }

    @Override public boolean reserveCoordinatorStatement(ExecutionAnchor anchor) {
        return local.reserveCoordinatorStatement(anchor);
    }

    @Override public void queued(String queryId, String sql, QuerySession session, QueryStateMachine state,
            ExecutionAnchor anchor) {
        local.queued(queryId, sql, session, state, anchor);
    }

    @Override public void queuedScheduledQuality(String queryId, String sql, QuerySession session,
            QueryStateMachine state, ExecutionAnchor anchor, ScheduledQualityTerm term) {
        local.queuedScheduledQuality(queryId, sql, session, state, anchor, term);
    }

    @Override public Optional<QueryAcceptance> findAcceptance(String principal, String idempotencyKeyDigest) {
        return local.findAcceptance(principal, idempotencyKeyDigest);
    }

    @Override public Optional<QueryAcceptance> findAcceptance(QuerySession session,
            QueryAcceptanceRequest request, String sql) {
        return accepted.replayRetained(session, request, sql);
    }

    @Override public void purgeExpiredAcceptances() {
        local.purgeExpiredAcceptances();
    }

    @Override public void terminal(QueryTerminalCleanup.Context context) {
        local.terminal(context);
    }

    @Override public Optional<QueryState> lookup(String queryId) {
        return local.lookup(queryId);
    }

    @Override public Optional<QueryState> lookupForPrincipal(String queryId, String principal) {
        return local.lookupForPrincipal(queryId, principal);
    }

    @Override public void setOwner(String owner) {
        local.setOwner(owner);
    }

    @Override public Optional<Predicate<ExecutionAnchor>> durableRetirement() {
        return local.durableRetirement();
    }

    @Override public void purgeLocal(String queryId, QueryStateMachine state) {
        local.purgeLocal(queryId, state);
    }

    @Override public boolean hasLatestEvent(String queryId) {
        return local.hasLatestEvent(queryId);
    }

    @Override public void appendQueryEvent(QueryStateEvent event) {
        local.appendQueryEvent(event);
    }

    @Override public void appendQueryEventSync(QueryStateEvent event) {
        local.appendQueryEventSync(event);
    }

    @Override public void appendTaskEvent(TaskStateEvent event) {
        local.appendTaskEvent(event);
    }

    @Override public void appendTaskEventSync(TaskStateEvent event) {
        local.appendTaskEventSync(event);
    }

    @Override public void purgeQuery(String queryId) {
        local.purgeQuery(queryId);
    }

    @Override public void close() {
        local.close();
    }

    @Override public boolean isDrained() {
        return local.isDrained();
    }

    @Override public Optional<QueryStateEvent> latestQueryEvent(String queryId) {
        return local.latestQueryEvent(queryId);
    }

    @Override public Optional<String> latestQueryStateForPrincipal(String queryId, String principal) {
        return local.latestQueryStateForPrincipal(queryId, principal);
    }

    @Override public Optional<ReceiptRecovery> recoverReceipt(String queryId, String principal, String ticket) {
        return local.recoverReceipt(queryId, principal, ticket);
    }
}
