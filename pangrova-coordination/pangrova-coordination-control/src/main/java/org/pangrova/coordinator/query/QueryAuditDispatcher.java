package org.pangrova.coordinator.query;

import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.profiling.OperatorStatsSource;

import java.util.List;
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
    private final OperatorStatsSource operatorStats;

    QueryAuditDispatcher(QueryAuditEmitter auditEmitter, LineageEventEmitter lineageEmitter,
            QueryDispatcher queryDispatcher, OperatorStatsSource operatorStats) {
        this(auditEmitter, lineageEmitter, queryDispatcher, QueryEventDispatcher.of(), false, operatorStats);
    }

    QueryAuditDispatcher(QueryAuditEmitter auditEmitter, LineageEventEmitter lineageEmitter,
            QueryDispatcher queryDispatcher, QueryEventDispatcher events, boolean journalCommitsLineage,
            OperatorStatsSource operatorStats) {
        this.auditEmitter = auditEmitter;
        this.queryDispatcher = queryDispatcher;
        QueryEventDispatcher parent = events == null ? QueryEventDispatcher.of() : events;
        lineageEnabled = lineageEmitter != null;
        this.lineageEmitter = lineageEmitter;
        this.journalCommitsLineage = journalCommitsLineage && lineageEnabled && lineageEmitter.isDurable();
        this.events = parent;
        this.operatorStats = operatorStats;
    }

    /**
     * The one terminal audit record both the durable ledger and the event bus observe: the Coordinator's own
     * frozen facts joined with the Native attempt reports this process still retains.
     */
    private QueryAuditRecord freezeAudit(String queryId, QueryStateMachine state) {
        var frozen = state.freezeTerminalAudit(queryId);
        List<OperatorStatsSource.Attempt> attempts = operatorStats == null
                ? List.of() : operatorStats.attemptStats(queryId);
        if (attempts.isEmpty()) {
            return frozen;
        }
        Long cpuTimeMs = null;
        Long spilledBytes = null;
        for (var attempt : attempts) {
            // Storage and delivery events can arrive before Velox creates any operators.
            if (attempt.cpuTimeMs() != null) {
                cpuTimeMs = cpuTimeMs == null ? attempt.cpuTimeMs() : Math.addExact(cpuTimeMs, attempt.cpuTimeMs());
            }
            for (var operator : attempt.operators()) {
                spilledBytes = spilledBytes == null ? operator.spillBytes()
                        : Math.addExact(spilledBytes, operator.spillBytes());
            }
        }
        return frozen.withNativeTelemetry(attempts.size(), cpuTimeMs, spilledBytes);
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
            if (journalCommitsLineage && state.hasJournalOwnership() && !state.hasJournalPublisher()) {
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
        var audit = freezeAudit(queryId, state);
        emitTerminal(queryId, state, QueryState.FINISHED, Optional.empty(), audit);
        if (auditEmitter != null) {
            auditEmitter.emitQueryTerminal(QueryState.FINISHED, audit, null);
        }
    }

    @Override
    public void emitAuditFailed(String queryId, QueryStateMachine state, QueryFailure error) {
        String message = error == null ? "unknown" : error.message();
        var audit = freezeAudit(queryId, state);
        emitTerminal(queryId, state, QueryState.FAILED, Optional.of(message), audit);
        if (auditEmitter != null) {
            auditEmitter.emitQueryTerminal(QueryState.FAILED, audit, message);
        }
    }

    @Override
    public void emitAuditCancelled(String queryId, QueryStateMachine state) {
        var audit = freezeAudit(queryId, state);
        emitTerminal(queryId, state, QueryState.CANCELLED, Optional.empty(), audit);
        if (auditEmitter != null) {
            auditEmitter.emitQueryTerminal(QueryState.CANCELLED, audit, null);
        }
    }

    @Override
    public void emitTableAccessedAudit(String queryId, String catalog, String schema,
            String table, QuerySession session) {
        if (auditEmitter != null) auditEmitter.emitTableAccessed(queryId, catalog, schema, table, session);
    }

    @Override
    public QueryLineageFact terminalFact(String queryId, QueryStateMachine state, QueryState target) {
        // A completed manual child still needs the actual split revisions before the dispatch ledger is
        // released. Without an emitter the frozen fact stays with this owner and never enters a journal.
        if (!lineageEnabled && (target != QueryState.FINISHED || state.getState() != QueryState.FINISHED
                || state.manualQualityRead().isEmpty() || !state.hasJournalOwnership()
                || state.journalGrant() == null || !queryId.equals(state.journalGrant().executionId())
                || state.lineageMetadata().inputs().size() != 1)) {
            LOG.debug("event=lineage_skip reason=governance_disabled queryId={}", queryId);
            return null;
        }
        LineageEventType phase = switch (target) {
            case FINISHED -> LineageEventType.COMPLETE;
            case FAILED -> LineageEventType.FAIL;
            case CANCELLED -> LineageEventType.ABORT;
            default -> throw new IllegalArgumentException("Lineage requires a terminal query state");
        };
        var terminal = state.freezeLineage(phase, () -> {
            String failureMessage = phase == LineageEventType.FAIL
                    ? state.getError().map(QueryFailure::message).orElse("unknown") : null;
            var lineage = terminalLineage(queryId, state);
            String namespace = lineageEnabled ? lineageEmitter.namespace() : lineage.inputs().get(0).namespace();
            return new QueryLineageFact(namespace, queryId, phase,
                    System.currentTimeMillis(), null, failureMessage, lineage);
        });
        return lineageEnabled ? terminal : null;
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
            Optional<String> error, QueryAuditRecord audit) {
        QueryLineageFact fact = terminalFact(queryId, state, state.getState());
        QueryLineageMetadata lineage = terminalLineage(queryId, state);
        // Cleanup already published both facts for unjournaled work. The durable journal publishes owned facts.
        if (fact != null && state.hasJournalOwnership()) {
            if (journalCommitsLineage && !state.hasJournalPublisher()) {
                lineageEmitter.committedFactAvailable();
            } else {
                lineageEmitter.record(fact);
            }
        }
        queryDispatcher.releaseLineage(queryId);
        // One frozen record is the single provenance for both the ledger and the event bus: a commit-proven row
        // count and Native-measured CPU appear only when they exist, and an unmeasured quantity stays absent.
        events.fireQueryCompleted(new QueryCompletedEvent(queryId, state.getSql(), state.getAuditPrincipal(),
                finalState,
                state.getCreatedAt().toEpochMilli(), fact == null ? System.currentTimeMillis() : fact.timestampMs(),
                QueryStatistics.coordinatorFacts(state.getDurationMs(), audit.nativeCpuTimeMs(),
                        audit.outputRows()),
                error, lineage));
    }

    public static QueryAuditEmitter createAuditEmitter(AuditEventEmitter emitter,
            org.pangrova.query.api.audit.QueryAuditSink service) {
        if (emitter == null && service == null) return null;
        return new QueryAuditEmitter(emitter == null ? null : emitter::emit, service);
    }
}
