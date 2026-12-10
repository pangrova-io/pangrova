package org.pangrova.coordinator.query;

import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.Optional;

import org.pangrova.query.audit.QueryAuditEmitter;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.event.QueryEventDispatcher;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.event.QueryCompletedEvent;
import org.pangrova.query.api.event.QueryCreatedEvent;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.api.event.QueryStatistics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Logical query admission and terminal telemetry; task completion never publishes query lineage. */
final class QueryAuditDispatcher implements org.pangrova.query.lifecycle.QueryAuditPort {
    private static final Logger LOG = LoggerFactory.getLogger(QueryAuditDispatcher.class);
    private final QueryAuditEmitter auditEmitter;
    private final QueryDispatcher queryDispatcher;
    private final QueryEventDispatcher events;
    private final boolean lineageEnabled;
    private final LineageEventEmitter lineageEmitter;
    private final boolean journalCommitsLineage;

    QueryAuditDispatcher(QueryAuditEmitter auditEmitter, LineageEventEmitter lineageEmitter,
            QueryDispatcher queryDispatcher) {
        this(auditEmitter, lineageEmitter, queryDispatcher, QueryEventDispatcher.of(), false);
    }

    QueryAuditDispatcher(QueryAuditEmitter auditEmitter, LineageEventEmitter lineageEmitter,
            QueryDispatcher queryDispatcher, QueryEventDispatcher events, boolean journalCommitsLineage) {
        this.auditEmitter = auditEmitter;
        this.queryDispatcher = queryDispatcher;
        QueryEventDispatcher parent = events == null ? QueryEventDispatcher.of() : events;
        lineageEnabled = lineageEmitter != null;
        this.lineageEmitter = lineageEmitter;
        this.journalCommitsLineage = journalCommitsLineage && lineageEnabled && lineageEmitter.isDurable();
        this.events = parent;
    }

    @Override
    public QueryLineageFact prepareSubmittedLineage(String queryId, String sql, QuerySession session,
            QueryStateMachine state) {
        if (!lineageEnabled) return null;
        return state.freezeLineage(LineageEventType.START,
                () -> new QueryLineageFact(lineageEmitter.namespace(), queryId, LineageEventType.START,
                        state.getCreatedAt().toEpochMilli(), sql, null, QueryLineageMetadata.empty()));
    }

    @Override
    public void emitAuditSubmitted(String queryId, String sql, QuerySession session, QueryStateMachine state) {
        String principal = session.userIdentity() == null ? "anonymous" : session.userIdentity().principal();
        QueryLineageFact fact = prepareSubmittedLineage(queryId, sql, session, state);
        if (fact != null) {
            if (journalCommitsLineage && state.hasJournalOwnership()) {
                lineageEmitter.committedFactAvailable();
            } else {
                lineageEmitter.record(fact);
            }
        }
        events.fireQueryCreated(new QueryCreatedEvent(queryId, sql, principal, state.getCreatedAt().toEpochMilli()));
        if (auditEmitter != null) auditEmitter.emitQuerySubmitted(queryId, sql, session);
    }

    @Override
    public void emitAuditCompleted(String queryId, QueryStateMachine state) {
        emitTerminal(queryId, state, QueryState.FINISHED, Optional.empty());
        if (auditEmitter != null) {
            auditEmitter.emitQueryTerminal(QueryState.FINISHED, state.freezeTerminalAudit(queryId), null);
        }
    }

    @Override
    public void emitAuditFailed(String queryId, QueryStateMachine state, QueryFailure error) {
        String message = error == null ? "unknown" : error.message();
        emitTerminal(queryId, state, QueryState.FAILED, Optional.of(message));
        if (auditEmitter != null) {
            auditEmitter.emitQueryTerminal(QueryState.FAILED, state.freezeTerminalAudit(queryId), message);
        }
    }

    @Override
    public void emitAuditCancelled(String queryId, QueryStateMachine state) {
        emitTerminal(queryId, state, QueryState.CANCELLED, Optional.empty());
        if (auditEmitter != null) {
            auditEmitter.emitQueryTerminal(QueryState.CANCELLED, state.freezeTerminalAudit(queryId), null);
        }
    }

    @Override
    public void emitTableAccessedAudit(String queryId, String catalog, String schema,
            String table, QuerySession session) {
        if (auditEmitter != null) auditEmitter.emitTableAccessed(queryId, catalog, schema, table, session);
    }

    @Override
    public QueryLineageFact terminalFact(String queryId, QueryStateMachine state, QueryState target) {
        if (!lineageEnabled) {
            LOG.debug("event=lineage_skip reason=governance_disabled queryId={}", queryId);
            return null;
        }
        LineageEventType phase = switch (target) {
            case FINISHED -> LineageEventType.COMPLETE;
            case FAILED -> LineageEventType.FAIL;
            case CANCELLED -> LineageEventType.ABORT;
            default -> throw new IllegalArgumentException("Lineage requires a terminal query state");
        };
        return state.freezeLineage(phase, () -> {
            String failureMessage = phase == LineageEventType.FAIL
                    ? state.getError().map(QueryFailure::message).orElse("unknown") : null;
            return new QueryLineageFact(lineageEmitter.namespace(), queryId, phase,
                    System.currentTimeMillis(), null, failureMessage, terminalLineage(queryId, state));
        });
    }

    /** The captured logical lineage joined with the source revisions the dispatched splits pinned. */
    private QueryLineageMetadata terminalLineage(String queryId, QueryStateMachine state) {
        return queryDispatcher.lineageWithObservedSnapshots(queryId, state.lineageMetadata());
    }

    /** Unadmitted failures also require a committed fact before logical cleanup can be released. */
    @Override
    public void persistTerminalLineage(String queryId, QueryStateMachine state) {
        QueryLineageFact fact = terminalFact(queryId, state, state.getState());
        if (fact != null) {
            QueryLineageFact start = state.lineageStart();
            if (start == null) throw new IllegalStateException("Query has no frozen START lineage fact");
            lineageEmitter.record(start);
            lineageEmitter.record(fact);
        }
    }

    private void emitTerminal(String queryId, QueryStateMachine state, QueryState finalState,
            Optional<String> error) {
        QueryLineageFact fact = terminalFact(queryId, state, state.getState());
        QueryLineageMetadata lineage = terminalLineage(queryId, state);
        // Cleanup already published both facts for unjournaled work. The durable journal publishes owned facts.
        if (fact != null && state.hasJournalOwnership()) {
            if (journalCommitsLineage) {
                lineageEmitter.committedFactAvailable();
            } else {
                lineageEmitter.record(fact);
            }
        }
        queryDispatcher.releaseLineage(queryId);
        // The commit is the only place a row count is proven, so a write query reports its published rows and
        // every other query reports absence rather than a zero the engine never measured.
        var committed = state.committedWrite();
        events.fireQueryCompleted(new QueryCompletedEvent(queryId, state.getSql(), state.getAuditPrincipal(),
                finalState,
                state.getCreatedAt().toEpochMilli(), fact == null ? System.currentTimeMillis() : fact.timestampMs(),
                QueryStatistics.wallTimeAndCommittedRows(state.getDurationMs(),
                        committed == null ? null : committed.rowsWritten()), error, lineage));
    }

    public static QueryAuditEmitter createAuditEmitter(AuditEventEmitter emitter,
            org.pangrova.query.api.audit.QueryAuditSink service) {
        if (emitter == null && service == null) return null;
        return new QueryAuditEmitter(emitter == null ? null : emitter::emit, service);
    }
}
