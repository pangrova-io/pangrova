package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;

import java.util.Map;
import java.util.Optional;

/** Bind a retained read to its original queued event before selecting a plan. */
final class MetaReadAdmission {
    private static final int MAX_SQL_LENGTH = 1024;

    private MetaReadAdmission() {}

    /** Freeze once at initial SQL acceptance. Replays cannot reset the query or retention clock. */
    static Optional<java.time.Instant> originalReadDeadline(String sql, String raw, java.time.Instant created,
            java.time.Duration timeout, long retentionMs) {
        if (sql == null || sql.length() > MAX_SQL_LENGTH || timeout.isNegative() || timeout.isZero()
                || retentionMs <= 0 || !QueryRequestFingerprint.request(new SubmitQueryRequest(sql, Map.of())).equals(raw)) {
            return Optional.empty();
        }
        try {
            var parsed = org.pangrova.parser.syntax.TimeTravelSqlClauses.extract(sql);
            if (!org.pangrova.coordinator.query.execution.phase.CompilationPhase.canRetainRead(parsed)) {
                return Optional.empty();
            }
        } catch (RuntimeException invalid) {
            return Optional.empty();
        }
        var retention = java.time.Duration.ofMillis(retentionMs);
        return Optional.of(created.plus(timeout.compareTo(retention) <= 0 ? timeout : retention)
                .truncatedTo(java.time.temporal.ChronoUnit.MICROS));
    }

    static QueryStateEvent require(QueryStateMachine state, CoordinatorTaskTracker tracker,
            SubmitTaskRequest request) {
        var event = requireIssued(state, tracker, request);
        var task = request.taskRequest();
        var security = task.getSecurity();
        if (!state.hasJournalPublisher() || event.acceptance() == null
                || !event.acceptance().principal().equals(security.getPrincipal())) throw denied();
        var subject = new SourceIssuerIntentCodec.Owner(security.getTenantId(), security.getPrincipal());
        if (org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)) {
            requireFingerprint(event, subject, MetaShuffleReadEvidence.require(state.requireSelectedReadPlan()).session());
        } else if (task.getSplitsCount() == 0) {
            requireFingerprint(event, subject, Optional.empty());
        } else if (state.requireSelectedReadPlan() instanceof MetaNativeAnnStage.Evidence ann) {
            requireFingerprint(event,subject,ann.session(),16384);
        } else if (state.requireSelectedReadPlan() instanceof MetaPaimonReadEvidence paimon) {
            requireFingerprint(event, subject, paimon.session());
        } else if (state.requireSelectedReadPlan() instanceof MetaProtectedLanceEvidence protectedRead) {
            requireFingerprint(event,subject,protectedRead.session());
        } else if (state.requireSelectedReadPlan() instanceof MetaOrdinaryLanceEvidence ordinary) {
            requireFingerprint(event,subject,ordinary.session());
        } else if (state.requireSelectedReadPlan() instanceof MetaExternalLanceEvidence registered) {
            requireFingerprint(event, subject, registered.session());
        } else {
            requireFingerprint(event, subject, MetaIcebergReadEvidence.require(state).session());
        }
        return event;
    }

    static QueryStateEvent requireIssued(QueryStateMachine state, CoordinatorTaskTracker tracker,
            SubmitTaskRequest request) {
        if (state == null || !state.hasJournalOwnership() || state.hasJoinedTerminal()) throw denied();
        requireTask(state, tracker, request);
        var event = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        if (!state.journalGrant().executionId().equals(event.queryId())
                || !event.context().coordinatorId().equals(state.journalGrant().ownerId())) throw denied();
        return event;
    }

    static MetaShuffleReadEvidence requireJoinedConsumer(QueryStateMachine state, CoordinatorTaskTracker tracker,
            SubmitTaskRequest request) {
        requireTask(state, tracker, request);
        var task = request.taskRequest();
        if (!org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)
                || task.getExchangeInputsCount() == 0 || task.getSplitsCount() != 0
                || !state.hasJoinedTerminal()) throw denied();
        var evidence = MetaShuffleReadEvidence.require(state.joinedReadPlan());
        if (evidence.session().isPresent()) throw denied();
        return evidence;
    }

    private static void requireTask(QueryStateMachine state, CoordinatorTaskTracker tracker,
            SubmitTaskRequest request) {
        var task = request.taskRequest();
        var attempt = task.getAttempt();
        var security = task.getSecurity();
        if (state == null
                || !state.isOwnedBy(security.getPrincipal()) || !security.getTenantId().equals(state.getTenantId())
                || request.copySourceRead() != null || !request.taskApproval().isEmpty()
                || !request.equals(tracker.getTaskRequest(attempt.getTaskId()))) {
            throw denied();
        }
        var phase = state.getState();
        if (phase != QueryState.SCHEDULING && phase != QueryState.RUNNING) {
            throw denied();
        }
        var owner = attempt.getExecutionOwner();
        var grant = state.journalGrant();
        if (grant == null || !grant.executionId().equals(attempt.getQueryOrJobId())
                || !owner.getOwnerId().equals(grant.ownerId())
                || !owner.getOwnerIncarnation().equals(grant.ownerIncarnation())
                || owner.getFencingToken() != grant.fencingToken()) {
            throw denied();
        }
    }

    static void requireFingerprint(QueryStateEvent event, SourceIssuerIntentCodec.Owner subject,
            Optional<SqlSessionState.Selection> session) {
        requireFingerprint(event,subject,session,MAX_SQL_LENGTH);
    }

    private static void requireFingerprint(QueryStateEvent event,SourceIssuerIntentCodec.Owner subject,
            Optional<SqlSessionState.Selection> session,int maxSqlLength) {
        String sql = event.sql();
        if (sql == null || sql.length() > maxSqlLength) {
            throw denied();
        }
        var origin = session.<SourceIssuerIntentCodec.QueryOrigin>map(
                revision -> new SourceIssuerIntentCodec.Session(revision.sessionId(), revision.revision()))
                .orElseGet(SourceIssuerIntentCodec.Ordinary::new);
        String raw = QueryRequestFingerprint.request(new SubmitQueryRequest(sql, Map.of()));
        String scoped = SourceIssuerIntentCodec.scopedRequestCommitment(subject, origin, raw);
        if (!event.acceptance().requestFingerprint().equals(scoped)) {
            throw denied();
        }
    }

    private static IllegalStateException denied() {
        return new IllegalStateException("Read requires its original foreground admission and issued task");
    }
}
