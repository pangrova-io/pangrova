package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityRead;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;
import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.transport.client.exception.TransportConnectionException;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** One elected occurrence. A successor can only inspect the original operation, never issue a new one. */
final class MetaScheduledQualityRun implements ScheduledQualityRead {
    private final MetaQualitySchedules schedules;
    private final ScheduledQualityTerm term;
    private final MetaQualitySchedules.Current selected;
    private final Instant scheduledAt;
    private final Instant executionDeadline;
    private final String statement;
    private final QuerySession session;
    private volatile QualityCheckResult result;
    private volatile MetaQueryJournalPublisher.ScheduledEvent accepted;

    static Optional<MetaScheduledQualityRun> from(StatementExecutionContext context) {
        return context.stateMachine().scheduledQualityRead().map(MetaScheduledQualityRun.class::cast);
    }

    synchronized void bind(MetaQueryJournalPublisher.ScheduledEvent event) {
        if (accepted != null || !event.initial().owner().anchor().executionId().equals(session.queryId())
                || !event.initial().subject().equals(event.issuer().owner())
                || !key().equals(event.request().idempotencyKeyDigest())) {
            throw new SecurityException("Unexpected scheduled quality acceptance");
        }
        accepted = event;
    }

    SourceIssuerIntentCodec.Issuer issuer() {
        return accepted.issuer();
    }

    static MetaQueryJournalPublisher.InitialQueryEvent binding(StatementExecutionContext context) {
        return from(context).map(run -> run.original(context))
                .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.requireDdl(context));
    }

    private MetaQueryJournalPublisher.InitialQueryEvent original(StatementExecutionContext context) {
        var state = context.stateMachine();
        var binding = accepted.initial();
        var queued = state.journalEvent(QueryState.QUEUED, () -> {
            throw new SecurityException("Missing scheduled quality admission");
        });
        if (!context.queryId().equals(session.queryId()) || !state.getSql().equals(statement)
                || !context.session().userIdentity().equals(session.userIdentity())
                || !session.tenantId().equals(context.session().tenantId())
                || !binding.owner().anchor().equals(state.journalGrant())
                || !binding.acceptanceSha256().equals(state.journalAcceptanceSha256(queued))) {
            throw new SecurityException("Scheduled statement differs from its acceptance");
        }
        return binding;
    }

    private MetaScheduledQualityRun(MetaQualitySchedules schedules, ScheduledQualityTerm term,
            MetaQualitySchedules.Current selected, Instant scheduledAt, Instant executionDeadline,
            ExecutionTraceContextFactory traces) {
        this.schedules = schedules;
        this.term = term;
        this.selected = selected;
        this.scheduledAt = scheduledAt;
        this.executionDeadline = executionDeadline;
        var scope = selected.scope();
        statement = "RUN DATA QUALITY CHECK ON " + identifier(scope.catalog()) + "." + identifier(scope.schema())
                + "." + identifier(scope.table());
        var user = new UserIdentity(scope.principal(), Set.of(), Map.of(), Instant.now());
        String id = SourceIssuerIntentCodec.scheduledRunId(scope.tenant(), selected.rule().ruleId(), scheduledAt);
        session = new QuerySession(id, Map.of(), user, scope.tenant(), Optional.empty(), traces.capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false, OptionalLong.empty(),
                Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static String identifier(String name) {
        if (!name.matches("[a-z_][a-z0-9_]{0,255}")) {
            throw new IllegalArgumentException("Unsupported scheduled quality table identifier");
        }
        return name;
    }

    @Override public ScheduledQualityTerm term() { return term; }

    MetaQualitySchedules.Current selected() { return selected; }

    Instant executionDeadline() {
        return executionDeadline;
    }

    String original(String queryId, String sql, QuerySession actual) {
        if (!session.queryId().equals(queryId) || !statement.equals(sql)
                || !session.withTraceContext(actual.traceContext()).equals(actual)) {
            throw new SecurityException("Scheduled quality submission differs from the original");
        }
        requireCurrent();
        return rawRequest();
    }

    Optional<MetaQueryJournalPublisher.ScheduledEvent> acceptance() {
        return Optional.ofNullable(accepted);
    }

    String rawRequest() {
        return QueryRequestFingerprint.request(new SubmitQueryRequest(statement, Map.of()));
    }

    void requireCurrent() {
        if (schedules.current(selected.rule(), term.epoch()).filter(selected::equals).isEmpty()) {
            throw new SecurityException("Scheduled quality term or rule is no longer current");
        }
    }

    SourceIssuerIntentCodec.ScheduledRun origin(SourceIssuerIntentCodec.ScheduledQuality holder) {
        return new SourceIssuerIntentCodec.ScheduledRun(holder, selected.rule().ruleId(),
                selected.ruleRevision(), selected.scope().authorizationRevision(), scheduledAt);
    }

    String key() {
        return SourceIssuerIntentCodec.scheduledRunKey(session.tenantId(), selected.rule().ruleId(), scheduledAt);
    }

    synchronized void measured(QualityCheckResult value) {
        if (result != null || value.ruleId() != selected.rule().ruleId()
                || !selected.rule().equals(value.measurement().rule())) {
            throw new SecurityException("Scheduled result differs from its original rule");
        }
        result = value;
    }

    static Optional<QualityCheckResult> execute(MetaQualitySchedules schedules, ScheduledQualityTerm term,
            DataQualityRule rule, Instant scheduledAt, QueryManager queries, ExecutionTraceContextFactory traces,
            FlightResultFetcher results, Duration timeout, MetaScheduledQualityHistory history) {
        long end = System.nanoTime() + timeout.toNanos();
        var deadline = org.pangrova.metastore.client.MetaCallDeadline.absoluteAfter(timeout);
        var current = schedules.current(rule, term.epoch());
        if (current.isEmpty()) return Optional.empty();
        var run = new MetaScheduledQualityRun(schedules, term, current.orElseThrow(), scheduledAt, deadline, traces);
        var prior = history.read(run);
        if (prior.isPresent()) return prior;
        return Optional.of(run.submit(queries, results, end, history));
    }

    private QualityCheckResult submit(QueryManager queries, FlightResultFetcher results, long end,
            MetaScheduledQualityHistory history) {
        var id = session.queryId();
        try {
            remaining(end);
            queries.submitScheduledQualityQuery(id, statement, session, this);
        } catch (TimeoutException failure) {
            throw new CronScheduler.UnconfirmedException("Scheduled query expired before submission", failure);
        } catch (QueryRejectedException failure) {
            if (Thread.currentThread().isInterrupted() || accepted == null) throw failure;
            return history.resolve(this, failure);
        }
        var owner = queries.getStateMachine(id);
        if (owner == null) return history.resolve(this, null);
        if (owner.scheduledQualityRead().orElse(null) != this) {
            throw new CronScheduler.UnconfirmedException("Original scheduled quality owner unavailable", null);
        }
        try {
            var ready = await(owner, QueryWaitTarget.RESULT_OR_TERMINAL, end);
            if (ready.endpoint() != null) {
                long until = System.currentTimeMillis() + TimeUnit.NANOSECONDS.toMillis(remaining(end));
                try (var cursor = results.open(ready.endpoint(), until)) {
                    if (!cursor.next() || result == null
                            || !Long.toString(result.ruleId()).equals(cursor.value(0).toString())
                            || !Long.toString(result.totalRows()).equals(cursor.value(4).toString())
                            || !Long.toString(result.failedRows()).equals(cursor.value(5).toString())
                            || cursor.next()) {
                        throw new IllegalStateException("Unexpected scheduled quality output");
                    }
                }
            }
            var done = await(owner, QueryWaitTarget.DRAINED, end);
            if (done.state() != QueryState.FINISHED) {
                throw new CronScheduler.UnconfirmedException("Scheduled measurement was not confirmed", null);
            }
            if (result == null || ready.endpoint() == null) return history.resolve(this, null);
            return result;
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new CronScheduler.UnconfirmedException("Interrupted scheduled query", failure);
        } catch (ExecutionException | TransportConnectionException failure) {
            return history.resolve(this, failure);
        } catch (TimeoutException failure) {
            throw new CronScheduler.UnconfirmedException("Unknown scheduled query outcome", failure);
        }
    }

    private static QueryStateMachine.Status await(QueryStateMachine owner, QueryWaitTarget target, long end)
            throws InterruptedException, ExecutionException, TimeoutException {
        var observer = owner.awaitStatus(target, 0);
        try {
            return observer.get(remaining(end), TimeUnit.NANOSECONDS);
        } finally {
            observer.cancel(false);
        }
    }

    private static long remaining(long end) throws TimeoutException {
        long remaining = end - System.nanoTime();
        if (remaining <= 0) throw new TimeoutException("Scheduled check deadline exceeded");
        return remaining;
    }
}
