package org.pangrova.server.coordinator.governance;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.concurrency.ThreadSleeper;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.GovernanceQueryRunner;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityRead;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.table.api.policy.TablePolicyAuthority;
import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.transport.client.ResultCursor;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import org.pangrova.types.value.ColumnValue;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Executes a quality read through the Coordinator's ordinary admitted query pipeline and reads
 * the resulting Arrow stream from the Worker result endpoint.
 */
public final class CoordinatorQualityQueryRunner implements GovernanceQueryRunner {

    private static final long POLL_INTERVAL_MILLIS = 10L;

    private final QueryGateway queries;
    private final TenantResolver tenants;
    private final ExecutionTraceContextFactory traces;
    private final CursorOpener results;
    private final TargetVerifier targetVerifier;
    private final Duration timeout;
    private final Clock clock;
    private final LongSupplier monotonicNanos;

    public CoordinatorQualityQueryRunner(QueryManager queries, TenantResolver tenants,
            ExecutionTraceContextFactory traces, FlightResultFetcher results, Duration timeout,
            TablePolicyAuthority targets) {
        this(new QueryManagerGateway(Objects.requireNonNull(queries, "queries")), tenants, traces,
                Objects.requireNonNull(results, "results")::open, timeout, targetVerifier(targets),
                Clock.systemUTC(), System::nanoTime);
    }

    CoordinatorQualityQueryRunner(QueryGateway queries, TenantResolver tenants,
            ExecutionTraceContextFactory traces, CursorOpener results, Duration timeout,
            TargetVerifier targetVerifier, Clock clock, LongSupplier monotonicNanos) {
        this.queries = Objects.requireNonNull(queries, "queries");
        this.tenants = Objects.requireNonNull(tenants, "tenants");
        this.traces = Objects.requireNonNull(traces, "traces");
        this.results = Objects.requireNonNull(results, "results");
        this.targetVerifier = Objects.requireNonNull(targetVerifier, "targetVerifier");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("Quality query timeout must be positive");
        }
        this.clock = Objects.requireNonNull(clock, "clock");
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos, "monotonicNanos");
    }

    @Override
    public QualityQueryResult execute(QualityReadRequest request, QualityExecutionIdentity identity) {
        return executeRead(request, identity, null, null);
    }

    /** An occurrence binds one original term to both count and sample admissions. */
    public GovernanceQueryRunner forScheduledTerm(ScheduledQualityTerm term) {
        Objects.requireNonNull(term, "term");
        return (request, identity) -> executeRead(request, identity, term, null);
    }

    /** Only the scheduler's own immutable plan can be signed as a scheduled read. */
    public static String requireScheduledRead(ScheduledQualityRead read, String queryId, String originalSql,
            QuerySession session) {
        if (!(read instanceof ScheduledPlan plan) || !plan.session.queryId().equals(queryId)
                || !plan.sql.equals(originalSql) || session == null
                || !plan.session.withTraceContext(session.traceContext()).equals(session)) {
            throw new IllegalArgumentException("Scheduled quality does not match the original read");
        }
        return plan.fingerprint;
    }

    /** Created only after resolving the persisted subject and verifying the target table. */
    private static final class ScheduledPlan implements ScheduledQualityRead {
        private final ScheduledQualityTerm term;
        private final String sql;
        private final QuerySession session;
        private final String fingerprint;

        private ScheduledPlan(ScheduledQualityTerm term, QualityReadRequest request, String sql, QuerySession session) {
            this.term = term;
            this.sql = sql;
            this.session = session;
            this.fingerprint = ScheduledQualityFingerprint.of(term, request, sql, session);
        }

        @Override
        public ScheduledQualityTerm term() {
            return term;
        }
    }

    /** Count and sample queries share the suspended parent's charge, never its execution identity. */
    public GovernanceQueryRunner forParent(ExecutionAnchor parent) {
        Objects.requireNonNull(parent, "parent");
        return (request, identity) -> executeRead(request, identity, null, parent);
    }

    private QualityQueryResult executeRead(QualityReadRequest request,
            QualityExecutionIdentity identity, ScheduledQualityTerm term, ExecutionAnchor parent) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(identity, "identity");
        String sql = QualityReadSql.render(request);
        UserIdentity user = new UserIdentity(identity.principal(), Set.of(), Map.of(), clock.instant());
        ResolvedTenantContext resolved = tenants.resolve(user)
                .filter(ResolvedTenantContext::isActive)
                .orElseThrow(() -> new GovernanceQueryException(sql,
                        "Quality execution principal has no active tenant mapping"));
        if (!resolved.tenantId().equals(identity.tenantId())) {
            throw new GovernanceQueryException(sql,
                    "Quality execution tenant does not match the current tenant membership");
        }
        try {
            targetVerifier.verify(request);
        } catch (RuntimeException failure) {
            throw new GovernanceQueryException(sql,
                    "Quality target binding rejected: " + failure.getMessage(), failure);
        }

        String queryId = UUID.randomUUID().toString();
        QuerySession session = new QuerySession(queryId, Map.of(), user, resolved.tenantId(),
                Optional.empty(), traces.capture(),
                new QuerySession.SourceSelection(QualityReadSnapshots.selectors(request), Map.of(), Map.of()),
                Map.of(),
                false, OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        long started = monotonicNanos.getAsLong();
        try {
            QuerySubmissionResult submission;
            if (parent != null) {
                submission = queries.submitQualityRead(queryId, sql, session, parent);
            } else if (term != null) {
                submission = queries.submitScheduled(queryId, sql, session,
                        new ScheduledPlan(term, request, sql, session));
            } else {
                submission = queries.submit(queryId, sql, session);
            }
            ResultEndpoint endpoint = awaitResult(queryId, sql, submission, started);
            long elapsedNanos = Math.max(0L, monotonicNanos.getAsLong() - started);
            long remainingNanos = timeout.toNanos() - elapsedNanos;
            if (remainingNanos <= 0L) {
                throw new GovernanceQueryException(sql, "Quality query timed out");
            }
            long deadlineEpochMs = clock.millis() + TimeUnit.NANOSECONDS.toMillis(remainingNanos);
            var result = read(request, sql, endpoint, deadlineEpochMs);
            awaitCompletion(queryId, sql, submission, started);
            var observed = queries.sources(queryId, request, result);
            if (request.type() == QualityQueryType.SAMPLES && !request.sources().equals(observed)) {
                throw new GovernanceQueryException(sql, "Quality sample source revisions differ from counts");
            }
            return new QualityQueryResult(result.totalRows(), result.failedRows(), result.failingSamples(), observed);
        } catch (GovernanceQueryException failure) {
            throw cancelForFailure(queryId, failure);
        } catch (RuntimeException failure) {
            throw cancelForFailure(queryId, new GovernanceQueryException(sql,
                    "Quality query failed: " + failure.getMessage(), failure));
        }
    }

    private ResultEndpoint awaitResult(String queryId, String sql, QuerySubmissionResult submission, long started) {
        long budget = timeout.toNanos();
        while (true) {
            QueryState state = queries.state(queryId).orElse(null);
            if (state == null) {
                if (submission.state() == QueryState.FINISHED && submission.resultEndpoint() != null) {
                    return submission.resultEndpoint();
                }
                if (submission.state() == QueryState.FAILED) {
                    throw failed(sql, queryId, "unknown failure");
                }
                if (submission.state() == QueryState.CANCELLED) {
                    throw new GovernanceQueryException(sql, "Quality query was cancelled");
                }
                throw new GovernanceQueryException(sql, "Quality query observer lost the issued query");
            }
            if (state == QueryState.FAILED) {
                String detail = queries.failure(queryId)
                        .map(f -> f.errorCode() + ": " + f.message())
                        .orElse("unknown failure");
                throw failed(sql, queryId, detail);
            }
            if (state == QueryState.CANCELLED) {
                throw new GovernanceQueryException(sql, "Quality query was cancelled");
            }
            ResultEndpoint endpoint = queries.endpoint(queryId).orElse(submission.resultEndpoint());
            if (endpoint != null) return endpoint;
            if (state == QueryState.FINISHED) {
                throw new GovernanceQueryException(sql, "Quality query finished without a result endpoint");
            }
            if (monotonicNanos.getAsLong() - started >= budget) {
                throw new GovernanceQueryException(sql, "Quality query timed out after " + timeout.toMillis() + "ms");
            }
            ThreadSleeper.sleepQuietly(POLL_INTERVAL_MILLIS);
            if (Thread.currentThread().isInterrupted()) {
                throw new GovernanceQueryException(sql, "Quality query wait was interrupted");
            }
        }
    }

    private void awaitCompletion(String queryId, String sql, QuerySubmissionResult submission, long started) {
        while (true) {
            QueryState state = queries.state(queryId).orElse(
                    submission.state() == QueryState.FINISHED ? QueryState.FINISHED : null);
            if (state == null) {
                throw new GovernanceQueryException(sql, "Quality query observer lost the issued query");
            }
            if (state == QueryState.FAILED) {
                String detail = queries.failure(queryId)
                        .map(f -> f.errorCode() + ": " + f.message()).orElse("unknown failure");
                throw failed(sql, queryId, detail);
            }
            if (state == QueryState.CANCELLED) {
                throw new GovernanceQueryException(sql, "Quality query was cancelled");
            }
            if (monotonicNanos.getAsLong() - started >= timeout.toNanos()) {
                throw new GovernanceQueryException(sql, "Quality query timed out after " + timeout.toMillis() + "ms");
            }
            if (state == QueryState.FINISHED && queries.drained(queryId)) return;
            ThreadSleeper.sleepQuietly(POLL_INTERVAL_MILLIS);
            if (Thread.currentThread().isInterrupted()) {
                throw new GovernanceQueryException(sql, "Quality query wait was interrupted");
            }
        }
    }

    private static GovernanceQueryException failed(String sql, String queryId, String detail) {
        return new GovernanceQueryException(sql, "Quality query failed: " + detail);
    }

    private GovernanceQueryException cancelForFailure(String queryId, GovernanceQueryException failure) {
        try {
            queries.cancel(queryId);
        } catch (RuntimeException cancellationFailure) {
            failure.addSuppressed(cancellationFailure);
        }
        return failure;
    }

    private QualityQueryResult read(QualityReadRequest request, String sql,
            ResultEndpoint endpoint, long deadlineEpochMs) {
        try (ResultCursor cursor = results.open(endpoint, deadlineEpochMs)) {
            return request.type() == org.pangrova.governance.api.enums.QualityQueryType.COUNTS
                    ? readCounts(cursor, sql) : readSamples(cursor, sql);
        } catch (GovernanceQueryException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new GovernanceQueryException(sql,
                    "Quality query result fetch failed: " + failure.getMessage(), failure);
        }
    }

    private static QualityQueryResult readCounts(ResultCursor cursor, String sql) {
        List<ColumnDescriptor> columns = cursor.columns();
        int totalIndex = columnIndex(columns, "total_rows", sql);
        int failedIndex = columnIndex(columns, "failed_rows", sql);
        if (!cursor.next()) {
            throw new GovernanceQueryException(sql, "Quality count query returned no rows");
        }
        long totalRows = requireCount(ColumnValue.of(cursor.value(totalIndex)), "total_rows", sql);
        long failedRows = requireCount(ColumnValue.of(cursor.value(failedIndex)), "failed_rows", sql);
        if (cursor.next()) {
            throw new GovernanceQueryException(sql, "Quality count query returned more than one row");
        }
        if (failedRows > totalRows) {
            throw new GovernanceQueryException(sql,
                    "Quality count query returned failed_rows greater than total_rows");
        }
        return new QualityQueryResult(totalRows, failedRows, List.of(), Map.of());
    }

    private static QualityQueryResult readSamples(ResultCursor cursor, String sql) {
        int width = cursor.columns().size();
        List<List<String>> samples = new ArrayList<>();
        while (cursor.next()) {
            if (samples.size() >= QualityQueryResult.MAX_SAMPLES) {
                throw new GovernanceQueryException(sql, "Quality sample query exceeded its row bound");
            }
            List<String> row = new ArrayList<>(width);
            for (int column = 0; column < width; column++) {
                ColumnValue value = ColumnValue.of(cursor.value(column));
                row.add(value instanceof ColumnValue.NullValue ? null : ColumnValue.toRaw(value).toString());
            }
            samples.add(row);
        }
        return new QualityQueryResult(samples.size(), samples.size(), samples, Map.of());
    }

    private static int columnIndex(List<ColumnDescriptor> columns, String expected, String sql) {
        int found = -1;
        for (int index = 0; index < columns.size(); index++) {
            String name = columns.get(index).name();
            if (name != null && name.toLowerCase(Locale.ROOT).equals(expected)) {
                if (found >= 0) {
                    throw new GovernanceQueryException(sql, "Quality count query has duplicate " + expected);
                }
                found = index;
            }
        }
        if (found < 0) {
            throw new GovernanceQueryException(sql, "Quality count query is missing " + expected);
        }
        return found;
    }

    private static long requireCount(ColumnValue value, String column, String sql) {
        long parsed;
        if (value instanceof ColumnValue.LongValue integer) {
            parsed = integer.value();
        } else if (value instanceof ColumnValue.IntValue integer) {
            parsed = integer.value();
        } else if (value instanceof ColumnValue.DecimalValue decimal) {
            try {
                parsed = decimal.value().longValueExact();
            } catch (ArithmeticException overflow) {
                throw new GovernanceQueryException(sql, "Quality count column " + column + " is out of range");
            }
        } else if (value instanceof ColumnValue.StringValue text) {
            try {
                parsed = Long.parseLong(text.value());
            } catch (NumberFormatException malformed) {
                throw new GovernanceQueryException(sql, "Quality count column " + column + " is not an integer");
            }
        } else {
            throw new GovernanceQueryException(sql, "Quality count column " + column + " is missing or not an integer");
        }
        if (parsed < 0L) {
            throw new GovernanceQueryException(sql, "Quality count column " + column + " is negative");
        }
        return parsed;
    }

    private static TargetVerifier targetVerifier(TablePolicyAuthority targets) {
        Objects.requireNonNull(targets, "targets");
        return request -> {
            var current = targets.requireAssignableTable(
                    request.catalog(), request.schema(), request.table());
            if (!current.tableId().equals(request.tableId())) {
                throw new org.pangrova.security.api.exception.AccessDeniedException(
                        "Quality rule target table identity changed before execution");
            }
        };
    }

    @FunctionalInterface
    interface TargetVerifier {
        void verify(QualityReadRequest request);
    }

    @FunctionalInterface
    interface CursorOpener {
        ResultCursor open(ResultEndpoint endpoint, long deadlineEpochMs);
    }

    interface QueryGateway {
        QuerySubmissionResult submit(String queryId, String sql, QuerySession session);
        default QuerySubmissionResult submitQualityRead(String queryId, String sql, QuerySession session,
                ExecutionAnchor parent) {
            throw new UnsupportedOperationException("Quality parent admission unavailable");
        }
        default QuerySubmissionResult submitScheduled(String queryId, String sql, QuerySession session,
                ScheduledQualityRead read) {
            throw new UnsupportedOperationException("Scheduled quality transaction fence unavailable");
        }
        Optional<QueryState> state(String queryId);
        boolean drained(String queryId);
        Map<String, SourceSnapshot> sources(String queryId, QualityReadRequest request, QualityQueryResult result);
        Optional<ResultEndpoint> endpoint(String queryId);
        Optional<QueryFailure> failure(String queryId);
        boolean cancel(String queryId);
    }

    private record QueryManagerGateway(QueryManager manager) implements QueryGateway {
        @Override public QuerySubmissionResult submit(String queryId, String sql, QuerySession session) {
            return manager.submitQuery(queryId, sql, session);
        }
        @Override public QuerySubmissionResult submitQualityRead(String queryId, String sql, QuerySession session,
                ExecutionAnchor parent) {
            return manager.submitQualityRead(queryId, sql, session, parent);
        }
        @Override public QuerySubmissionResult submitScheduled(String queryId, String sql, QuerySession session,
                ScheduledQualityRead read) {
            return manager.submitScheduledQualityQuery(queryId, sql, session, read);
        }
        @Override public Optional<QueryState> state(String queryId) { return manager.getQueryState(queryId); }
        @Override public Map<String, SourceSnapshot> sources(String queryId, QualityReadRequest request,
                QualityQueryResult result) {
            var owner = manager.getStateMachine(queryId);
            if (owner == null) {
                throw new GovernanceQueryException("", "Quality source owner is unavailable");
            }
            var fact = owner.terminalLineage().orElseThrow(() ->
                    new GovernanceQueryException("", "Missing completed quality source evidence"));
            return QualityReadSnapshots.observed(queryId, request, fact, owner.emptyReadTarget(), result);
        }

        @Override public boolean drained(String queryId) {
            var owner = manager.getStateMachine(queryId);
            return owner != null && manager.observeOwnerStatus(queryId, owner).drained();
        }
        @Override public Optional<ResultEndpoint> endpoint(String queryId) {
            return manager.getResultEndpoint(queryId);
        }
        @Override public Optional<QueryFailure> failure(String queryId) { return manager.getQueryError(queryId); }
        @Override public boolean cancel(String queryId) { return manager.cancelQuery(queryId); }
    }
}
