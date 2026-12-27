package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.ReservationAttempt;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.JournalEventContext;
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
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Meta-mode query journal lifecycle: every explicitly admitted SQL session
 * query must first obtain its original SourceAuthority FreezeQuery admission
 * and QueryJournal accepted assignment from MetaServer. The original
 * grant also owns its terminal event. Ordinary queries retain their
 * independently selected lifecycle.
 */
final class MetaQueryJournalLifecycle implements QueryJournalLifecyclePort {
    record Authority(CoordinatorMetaQueryJournalAcceptedAssignments assignments,
            Function<String, Optional<ExecutionAnchor>> currentGrant) {
        Authority {
            Objects.requireNonNull(assignments, "assignments");
            Objects.requireNonNull(currentGrant, "currentGrant");
        }

        MetaQueryJournalLifecycle open(QueryJournalLifecyclePort local) {
            return new MetaQueryJournalLifecycle(local, assignments, currentGrant);
        }
    }

    private final Function<String, Optional<ExecutionAnchor>> currentGrant;
    private final QueryJournalLifecyclePort local;
    private final CoordinatorMetaQueryJournalAcceptedAssignments accepted;

    MetaQueryJournalLifecycle(QueryJournalLifecyclePort local,
            CoordinatorMetaQueryJournalAcceptedAssignments accepted,
            Function<String, Optional<ExecutionAnchor>> currentGrant) {
        this.currentGrant = Objects.requireNonNull(currentGrant, "currentGrant");
        this.local = Objects.requireNonNull(local, "local");
        this.accepted = Objects.requireNonNull(accepted, "accepted");
    }

    @Override
    public QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor) {
        requireOrdinary(session);
        return local.accept(queryId, sql, session, state, request, retentionMs, anchor);
    }

    @Override
    public QueryAcceptanceAdmission acceptRecoverableRead(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor) {
        requireOrdinary(session);
        return local.acceptRecoverableRead(queryId, sql, session, state, request, retentionMs, anchor);
    }

    private static void requireOrdinary(QuerySession session) {
        if (session.sqlSessionAdmission().isPresent()) {
            throw new IllegalArgumentException("Selected SQL session requires original query acceptance");
        }
    }

    @Override
    public QueryAcceptanceAdmission acceptSession(String queryId, String originalSql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor) {
        if (anchor == null || !anchor.equals(state.journalGrant()) || !anchor.executionId().equals(queryId)
                || state.hasJournalOwnership()) {
            throw new IllegalStateException("Session admission requires the original execution grant");
        }
        var meta = accepted.accept(queryId, originalSql, session, request, retentionMs, anchor);
        if (!meta.newExecution()) {
            return meta;
        }
        var binding = CoordinatorMetaSqlSessionAdmission.journalBinding(session.sqlSessionAdmission().orElseThrow());
        var event = new JournalEventContext(binding.eventId(), binding.timestampMillis(), anchor.ownerId());
        var admission = new QueryStateEvent(event, queryId, state.getSql(), null,
                QueryState.QUEUED.name(), state.lineageStart(), meta.acceptance());
        state.bindSessionJournal(admission, new SessionTerminal(binding, request));
        return meta;
    }

    /** Per-query publication state lives exactly as long as its state machine.
     * A cleanup retry can resolve an uncertain write but cannot re-enter START. */
    private final class SessionTerminal implements Consumer<QueryStateEvent> {
        private final CoordinatorMetaSqlSessionAdmission.JournalBinding binding;
        private final QueryAcceptanceRequest request;
        private final ReservationAttempt attempt = new ReservationAttempt();
        private volatile boolean committed;

        private SessionTerminal(CoordinatorMetaSqlSessionAdmission.JournalBinding binding,
                QueryAcceptanceRequest request) {
            this.binding = binding;
            this.request = request;
        }

        @Override
        public void accept(QueryStateEvent event) {
            if (committed) return;
            var state = TerminalState.valueOf(event.state());
            var id = event.context().eventId();
            long timestamp = event.context().timestampMs();
            if (attempt.dispatched()) {
                accepted.confirmTerminal(binding, request, state, id, timestamp);
            } else {
                var grant = currentGrant.apply(event.queryId()).orElseThrow(
                        () -> new IllegalStateException("Session terminal requires the live original grant"));
                accepted.terminal(binding.owner(), grant, state, id, timestamp, binding.acceptanceSha256(), attempt);
            }
            committed = true;
        }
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
