package org.pangrova.coordinator.query;

import java.util.function.Predicate;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.persistence.query.api.enums.JournalAdmissionOutcome;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;

import org.pangrova.query.lifecycle.QueryStateMachine;

import org.pangrova.query.api.enums.QueryState;

import org.pangrova.query.api.session.QuerySession;

import java.util.Optional;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.exception.JournalWriteException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Records query lifecycle facts in the sole configured state journal. */
final class QueryJournalLifecycle
        implements org.pangrova.query.lifecycle.QueryJournalLifecyclePort {
    private static final Logger LOG = LoggerFactory.getLogger(QueryJournalLifecycle.class);
    private final QueryStateJournal journal;
    private volatile String coordinatorId;
    private final org.pangrova.query.lifecycle.QueryAuditPort audit;

    private final ScheduledQualityVerifier scheduledVerifier;

    QueryJournalLifecycle(QueryStateJournal journal) { this(journal, null, null); }

    QueryJournalLifecycle(QueryStateJournal journal, org.pangrova.query.lifecycle.QueryAuditPort audit,
            ScheduledQualityVerifier scheduledVerifier) {
        this.scheduledVerifier = scheduledVerifier;
        this.journal = journal;
        this.audit = audit;
    }
    QueryStateJournal journal() { return journal; }
    @Override public boolean reserveCoordinatorStatement(QueryStateMachine state) {
        return journal.reserveCoordinatorStatement(state.journalGrant());
    }
    @Override public void setOwner(String owner) { coordinatorId = owner; }
    @Override public Optional<Predicate<ExecutionAnchor>> durableRetirement() {
        return journal.durableRetirement();
    }

    @Override public void purgeLocal(String queryId, QueryStateMachine state) {
        if (state.hasJournalOwnership()) journal.purgeQuery(queryId);
    }

    @Override public void appendQueryEvent(QueryStateEvent event) { journal.appendQueryEvent(event); }
    @Override public void appendQueryEventSync(QueryStateEvent event) { journal.appendQueryEventSync(event); }
    @Override public void appendTaskEvent(TaskStateEvent event) { journal.appendTaskEvent(event); }
    @Override public void appendTaskEventSync(TaskStateEvent event) { journal.appendTaskEventSync(event); }
    @Override public void purgeQuery(String queryId) { journal.purgeQuery(queryId); }
    @Override public void close() { journal.close(); }
    @Override public boolean isDrained() { return journal.isDrained(); }
    @Override public Optional<QueryStateEvent> latestQueryEvent(String queryId) {
        return journal.latestQueryEvent(queryId);
    }
    @Override public Optional<String> latestQueryStateForPrincipal(String queryId, String principal) {
        return journal.latestQueryStateForPrincipal(queryId, principal);
    }
    @Override public boolean hasLatestEvent(String queryId) {
        return journal.latestQueryEvent(queryId).isPresent();
    }

    @Override
    public void queued(String queryId, String sql, QuerySession session, QueryStateMachine state,
            ExecutionAnchor anchor) {
        queued(queryId, sql, session, state, anchor, null);
    }

    @Override
    public void queuedScheduledQuality(String queryId, String originalSql, QuerySession session,
            QueryStateMachine state, ExecutionAnchor anchor, ScheduledQualityRead read) {
        if (scheduledVerifier == null) {
            throw new UnsupportedOperationException("Scheduled quality admission is not configured");
        }
        if (anchor == null || !anchor.executionId().equals(queryId)) {
            throw new IllegalArgumentException("Scheduled quality requires its original execution anchor");
        }
        scheduledVerifier.requireOriginal(read, queryId, originalSql, session);
        queued(queryId, state.getSql(), session, state, anchor, java.util.Objects.requireNonNull(read.term()));
    }

    private void queued(String queryId, String sql, QuerySession session, QueryStateMachine state,
            ExecutionAnchor anchor, ScheduledQualityTerm term) {
        QueryStateEvent fact = state.journalEvent(QueryState.QUEUED,
                () -> new QueryStateEvent(org.pangrova.query.api.journal.JournalEventContext.create(
                        System.currentTimeMillis(), coordinatorId), queryId, sql,
                        org.pangrova.query.api.session.JournalSessionPayload.encode(session),
                        QueryState.QUEUED.name(), state.lineageStart()));
        record(state, () -> {
            if (term != null) {
                journal.appendMaintenanceFencedAdmissionSync(fact, anchor,
                        new QueryStateJournal.MaintenanceAdmissionTerm(term.holder(), term.epoch()));
            } else if (anchor == null) {
                journal.appendQueryEventSync(fact);
            } else {
                journal.appendFencedAdmissionSync(fact, anchor);
            }
        });
    }

    @Override
    public QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor) {
        return accept(queryId, sql, session, state, request, retentionMs, anchor, false);
    }

    @Override
    public QueryAcceptanceAdmission acceptRecoverableRead(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor) {
        return accept(queryId, sql, session, state, request, retentionMs, anchor, true);
    }

    private QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor,
            boolean qualified) {
        var acceptance = QueryAcceptance.pending(request, queryId, retentionMs);
        QueryStateEvent fact = state.journalEvent(QueryState.QUEUED,
                () -> new QueryStateEvent(org.pangrova.query.api.journal.JournalEventContext.create(
                        System.currentTimeMillis(), coordinatorId), queryId, sql,
                        org.pangrova.query.api.session.JournalSessionPayload.encode(session),
                        QueryState.QUEUED.name(), state.lineageStart(), acceptance));
        boolean resumable = qualified && request.explicitKey() && session.sqlSessionAdmission().isEmpty();
        try {
            var admission = anchor == null
                    ? journal.acceptQuerySync(fact) : journal.acceptFencedQuerySync(fact, anchor);
            retainAccepted(fact, state, anchor, admission, resumable);
            return admission;
        } catch (JournalWriteException failure) {
            if (failure.admissionOutcome() == JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED) {
                if (anchor != null) return reconcileFencedAdmission(fact, anchor, state, failure, resumable);
                Optional<QueryAcceptance> existing;
                try {
                    existing = journal.findAcceptance(request.principal(), request.idempotencyKeyDigest());
                } catch (RuntimeException lookupFailure) {
                    failure.addSuppressed(lookupFailure);
                    state.retainJournalOwnership();
                    throw failure;
                }
                if (existing.isPresent()) {
                    if (!existing.get().requestFingerprint().equals(request.requestFingerprint())) {
                        throw new IdempotencyConflictException();
                    }
                    boolean newExecution = queryId.equals(existing.get().receipt().queryId());
                    if (newExecution) state.retainJournalOwnership();
                    return new QueryAcceptanceAdmission(newExecution, existing.get());
                }
                state.retainJournalOwnership();
            }
            if (isUniqueConflict(failure)) throw new IdempotencyConflictException();
            throw failure;
        }
    }

    private QueryAcceptanceAdmission reconcileFencedAdmission(QueryStateEvent fact, ExecutionAnchor anchor,
            QueryStateMachine state, JournalWriteException original, boolean resumable) {
        try {
            var admission = journal.acceptFencedQuerySync(fact, anchor);
            retainAccepted(fact, state, anchor, admission, resumable);
            return admission;
        } catch (JournalWriteException reconciled) {
            if (reconciled != original) reconciled.addSuppressed(original);
            if (isUniqueConflict(reconciled)) throw new IdempotencyConflictException();
            if (reconciled.admissionOutcome() == JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED) {
                state.retainJournalOwnership();
            }
            throw reconciled;
        }
    }

    private void retainAccepted(QueryStateEvent fact, QueryStateMachine state, ExecutionAnchor anchor,
            QueryAcceptanceAdmission admission, boolean resumable) {
        if (!admission.newExecution()) return;
        state.retainJournalOwnership();
        if (resumable && anchor != null && journal instanceof LiveReadCheckpointJournal checkpoints) {
            var eventId = fact.context().eventId();
            state.bindLiveReadCheckpointPermit(new QueryStateMachine.LiveReadCheckpointPermit(eventId,
                    bytes -> checkpoints.freezeLiveReadCheckpoint(anchor, eventId, bytes),
                    (stage, epoch, registration, publication) -> checkpoints.recordOriginalShuffle(
                            anchor, eventId, stage, epoch, registration, publication)));
        }
    }

    @Override
    public Optional<QueryAcceptance> findAcceptance(String principal, String idempotencyKeyDigest) {
        return journal.findAcceptance(principal, idempotencyKeyDigest);
    }

    @Override
    public void purgeExpiredAcceptances() {
        journal.purgeExpiredAcceptances();
    }

    private static boolean isUniqueConflict(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof java.sql.SQLException sql && "23505".equals(sql.getSQLState())) return true;
            current = current.getCause();
        }
        return false;
    }

    @Override
    public void terminal(QueryTerminalCleanup.Context context) {
        if (!context.state().hasJournalOwnership()) {
            if (audit != null) audit.persistTerminalLineage(context.queryId(), context.state());
            return;
        }
        var state = context.state();
        var grant = state.journalGrant();
        var terminal = state.getState();
        var fact = state.journalEvent(terminal,
                () -> new QueryStateEvent(org.pangrova.query.api.journal.JournalEventContext.create(
                        System.currentTimeMillis(), grant == null ? coordinatorId : grant.ownerId()),
                        context.queryId(), null, null, terminal.name(), audit == null ? null
                                : audit.terminalFact(context.queryId(), state, terminal),
                        null, grant == null ? null : terminalOutcome(state.status())));
        if (state.hasJournalPublisher()) {
            state.publishJournalTerminal(fact);
        } else if (grant == null) {
            journal.appendQueryEventSync(fact);
        } else {
            journal.appendOwnedTerminalSync(fact, grant);
        }
    }

    private static QueryTerminalOutcome terminalOutcome(QueryStateMachine.Status status) {
        var disposition = status.state() == QueryState.FINISHED
                && status.disposition() == ResultDisposition.STREAM
                ? ResultDisposition.UNAVAILABLE
                : ResultDisposition.NONE;
        var error = status.state() == QueryState.FAILED ? status.error() : null;
        return new QueryTerminalOutcome(disposition, error == null ? null
                : new QueryFailure(error.errorCode(), error.errorType(), error.message()), status.branchSelection());
    }

    @Override
    public Optional<ReceiptRecovery> recoverReceipt(String queryId, String principal, String ticket) {
        return journal.recoverReceipt(queryId, principal, ticket);
    }

    private static void record(QueryStateMachine state, Runnable append) {
        try {
            append.run();
            state.retainJournalOwnership();
        } catch (JournalWriteException failure) {
            if (failure.admissionOutcome() == JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED) {
                state.retainJournalOwnership();
            }
            throw failure;
        }
    }

    @Override
    public Optional<QueryState> lookup(String queryId) {
        return journal.latestQueryEvent(queryId).flatMap(event -> readState(queryId, event.state()));
    }

    @Override
    public Optional<QueryState> lookupForPrincipal(String queryId, String principal, String tenantClaim) {
        return latestQueryStateForPrincipal(queryId, principal).flatMap(state -> readState(queryId, state));
    }

    private static Optional<QueryState> readState(String queryId, String state) {
        try {
            return Optional.of(QueryState.valueOf(state));
        } catch (IllegalArgumentException malformed) {
            LOG.warn("event=journal_state_unparseable queryId={} state={}", queryId, state);
            return Optional.empty();
        }
    }
}
