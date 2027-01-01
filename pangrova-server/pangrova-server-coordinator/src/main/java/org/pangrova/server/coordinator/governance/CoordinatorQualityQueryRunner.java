package org.pangrova.server.coordinator.governance;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.concurrency.ThreadSleeper;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.GovernanceQueryRunner;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.StatementAuthorityBinding;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ManualQualityRead;
import org.pangrova.query.lifecycle.QueryStateMachine;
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
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Executes a quality read through the Coordinator's ordinary admitted query pipeline and reads
 * the resulting Arrow stream from the Worker result endpoint.
 */
public final class CoordinatorQualityQueryRunner implements GovernanceQueryRunner {

    private static final long POLL_INTERVAL_MILLIS = 10L;

    private final QueryGateway queries;
    private final Subject subject;
    private final ExecutionTraceContextFactory traces;
    private final CursorOpener results;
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
        this(queries, resolvedSubject(tenants, targetVerifier, clock), traces, results, timeout, clock, monotonicNanos);
    }

    private CoordinatorQualityQueryRunner(QueryGateway queries, Subject subject, ExecutionTraceContextFactory traces,
            CursorOpener results, Duration timeout, Clock clock, LongSupplier monotonicNanos) {
        this.queries = Objects.requireNonNull(queries, "queries");
        this.subject = Objects.requireNonNull(subject, "subject");
        this.traces = Objects.requireNonNull(traces, "traces");
        this.results = Objects.requireNonNull(results, "results");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("Quality query timeout must be positive");
        }
        this.clock = Objects.requireNonNull(clock, "clock");
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos, "monotonicNanos");
    }

    @FunctionalInterface
    private interface Subject {
        UserIdentity require(QualityReadRequest request, QualityExecutionIdentity identity, String sql);
    }

    private static Subject resolvedSubject(TenantResolver tenants, TargetVerifier targetVerifier, Clock clock) {
        Objects.requireNonNull(tenants, "tenants");
        Objects.requireNonNull(targetVerifier, "targetVerifier");
        return (request, identity, sql) -> {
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
            return user;
        };
    }

    /** Binds an authenticated RUN statement to one owned rule. The caller owns the Flight client. */
    public static Manual manual(QueryManager queries, ExecutionTraceContextFactory traces,
            FlightResultFetcher results, Duration timeout) {
        return new Manual(new QueryManagerGateway(Objects.requireNonNull(queries, "queries")), traces,
                Objects.requireNonNull(results, "results")::open, timeout);
    }

    /** No ordinary or scheduled submission capability escapes this factory. */
    public static final class Manual {
        private final QueryGateway queries;
        private final ExecutionTraceContextFactory traces;
        private final CursorOpener results;
        private final Duration timeout;

        Manual(QueryGateway queries, ExecutionTraceContextFactory traces, CursorOpener results, Duration timeout) {
            this.queries = Objects.requireNonNull(queries, "queries");
            this.traces = Objects.requireNonNull(traces, "traces");
            this.results = Objects.requireNonNull(results, "results");
            this.timeout = Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("Quality query timeout must be positive");
            }
        }

        /** Reauthorize both the count and the sample against the current rule and table revision. */
        public GovernanceQueryRunner forRule(ExecutionAnchor parent, QuerySession original, DataQualityRule rule,
                long ruleRevision, Consumer<QualityReadRequest> authorize) {
            return assigned(parent, original.queryId(), original.tenantId(), original.userIdentity(), rule,
                    ruleRevision, authorize, Optional.empty());
        }

        /** Only the bound writer acquires the complete roster. The child still executes as the rule owner. */
        public ManualRead forWrite(ExecutionAnchor parent, StatementAuthorityBinding session,
                org.pangrova.security.api.authentication.ForegroundAuthenticationProof proof,
                DataQualityRule rule,
                long ruleRevision, Consumer<QualityReadRequest> authorize, String commitFingerprint) {
            if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(commitFingerprint)
                    || commitFingerprint.equals("0".repeat(64))) {
                throw new SecurityException("Invalid write quality binding");
            }
            var user = proof.identity();
            var tenant = session.tenantId();
            if (!session.principal().equals(user.principal())) {
                throw new SecurityException("Changed write principal");
            }
            return assigned(parent, session.queryId(), tenant, user, rule, ruleRevision, authorize,
                    Optional.of(commitFingerprint));
        }

        private ManualRead assigned(ExecutionAnchor parent, String queryId, String tenant,
                UserIdentity user, DataQualityRule rule,
                long ruleRevision, Consumer<QualityReadRequest> authorize, Optional<String> fingerprint) {
            Objects.requireNonNull(authorize, "authorize");
            var owner = rule.executionIdentity();
            if (!parent.executionId().equals(queryId) || !rule.enabled() || owner == null
                    || ruleRevision < rule.ruleId()
                    || !owner.tenantId().equals(tenant)
                    || fingerprint.isEmpty() && !owner.principal().equals(user.principal())
                    || !owner.tenantId().equals(user.attributes().getOrDefault("tenant_id", tenant))) {
                throw new GovernanceQueryException("", "Quality rule does not belong to this RUN statement");
            }
            Subject subject = (request, identity, sql) -> {
                if (!owner.equals(identity) || rule.ruleId() != request.ruleId()
                        || !rule.catalogName().equals(request.catalog()) || !rule.schemaName().equals(request.schema())
                        || !rule.tableName().equals(request.table()) || !rule.tableId().equals(request.tableId())
                        || !rule.checkExpression().equals(request.expression())) {
                    throw new GovernanceQueryException(sql, "Quality read differs from its assigned rule");
                }
                authorize.accept(request);
                return fingerprint.isEmpty() ? user
                        : new UserIdentity(owner.principal(), Set.of(), Map.of(), java.time.Instant.now());
            };
            var runner = new CoordinatorQualityQueryRunner(queries, subject, traces, results, timeout,
                    Clock.systemUTC(), System::nanoTime);
            var borrowed = new Borrowed(parent, OptionalLong.of(ruleRevision), user.principal(), fingerprint);
            return new ManualRead((request, identity) -> runner.executeRead(request, identity, null, borrowed),
                    fingerprint.isPresent());
        }
    }

    private record Borrowed(ExecutionAnchor parent, OptionalLong ruleRevision, String principal,
            Optional<String> writeCommitFingerprint) {}

    /** Only the SQL runner creates an eligible child, after the current authorization check. */
    private static final class ManualPlan implements ManualQualityRead {
        private final ExecutionAnchor parent;
        private final long ruleRevision;
        private final String parentPrincipal;
        private final Optional<String> fingerprint;
        private final QualityReadRequest request;
        private final String sql;
        private final QuerySession session;
        private volatile boolean submitted;

        private ManualPlan(Borrowed borrowed, QualityReadRequest request, String sql, QuerySession session) {
            this.parent = borrowed.parent();
            this.parentPrincipal = borrowed.principal();
            this.fingerprint = borrowed.writeCommitFingerprint();
            this.ruleRevision = borrowed.ruleRevision().orElseThrow();
            this.request = request;
            this.sql = sql;
            this.session = session;
        }

        @Override public ExecutionAnchor parent() { return parent; }

        @Override
        public synchronized void requireOriginal(String queryId, String originalSql, QuerySession original) {
            if (submitted || parent.executionId().equals(queryId) || !session.queryId().equals(queryId)
                    || !sql.equals(originalSql) || !session.equals(original)) {
                throw new SecurityException("Manual quality submission differs from its original child");
            }
            submitted = true;
        }
    }

    /** Transient signing inputs from the actual parent and child. Never persist raw SQL in the child journal. */
    public record ManualSelection(ExecutionAnchor parent, String acceptanceSha256, ExecutionAnchor child,
            long ruleRevision, QualityReadRequest request, String sql, Optional<String> writeCommitFingerprint) {
        @Override public String toString() { return "ManualSelection[private]"; }
    }

    /** Join the borrowed local event to the single original live admission, without synthesizing a child receipt. */
    public static ManualSelection requireManualRead(QueryStateMachine child, QueryStateMachine parent) {
        if (child == null || parent == null || child == parent
                || !(child.manualQualityRead().orElse(null) instanceof ManualPlan plan) || !plan.submitted
                || parent.isTerminal() || child.isTerminal() || !parent.hasJournalPublisher()
                || !parent.hasJournalOwnership() || child.hasJournalPublisher() || !child.hasJournalOwnership()
                || !plan.parent.equals(parent.journalGrant()) || child.journalGrant() == null
                || !plan.session.queryId().equals(child.journalGrant().executionId())
                || !plan.session.tenantId().equals(child.getTenantId())
                || !plan.session.tenantId().equals(parent.getTenantId())
                || !child.isOwnedBy(plan.session.userIdentity().principal())
                || !parent.isOwnedBy(plan.parentPrincipal)
                || plan.fingerprint.isEmpty()
                && !plan.parentPrincipal.equals(plan.session.userIdentity().principal())) {
            throw new SecurityException("Manual quality requires its live authenticated parent and child");
        }
        var accepted = parent.journalEvent(QueryState.QUEUED, () -> {
            throw new SecurityException("Missing manual quality parent admission");
        });
        var local = child.journalEvent(QueryState.QUEUED, () -> {
            throw new SecurityException("Missing manual quality child admission");
        });
        if (!plan.parent.executionId().equals(accepted.queryId()) || accepted.acceptance() == null
                || !accepted.acceptance().principal().equals(plan.parentPrincipal)
                || !local.queryId().equals(plan.session.queryId()) || local.acceptance() != null
                || !plan.parent.ownerId().equals(local.context().coordinatorId())) {
            throw new SecurityException("Manual quality admission changed");
        }
        return new ManualSelection(plan.parent, parent.journalAcceptanceSha256(accepted), child.journalGrant(),
                plan.ruleRevision, plan.request, plan.sql, plan.fingerprint);
    }

    /** A single RUN can issue one count, then at most one sample of the same observed revision. */
    public static final class ManualRead implements GovernanceQueryRunner {
        private final GovernanceQueryRunner child;
        private final boolean writer;
        private QualityQueryType next = QualityQueryType.COUNTS;
        private Map<String, SourceSnapshot> sources = Map.of();
        private Runnable cleanBase;

        private ManualRead(GovernanceQueryRunner child, boolean writer) {
            this.child = child;
            this.writer = writer;
        }

        /** An append-only violation still requires a sample pin on the counted native version.
         * This read cannot return another owner's values, change the target or be replayed. */
        public void confirmCleanBase() {
            Runnable confirm;
            synchronized (this) {
                if (cleanBase == null) {
                    throw new GovernanceQueryException("", "Missing clean committed write count");
                }
                confirm = cleanBase;
                cleanBase = null;
            }
            confirm.run();
        }

        @Override
        public QualityQueryResult execute(QualityReadRequest request, QualityExecutionIdentity identity) {
            synchronized (this) {
                if (request.type() != next || !request.sources().equals(sources)) {
                    throw new GovernanceQueryException("", "Quality read does not follow its observed count");
                }
                next = null;
            }
            var result = child.execute(request, identity);
            if (request.type() == QualityQueryType.COUNTS) {
                if (result.sources().size() != 1) {
                    throw new GovernanceQueryException("", "Quality count requires one observed table revision");
                }
                if (result.failedRows() > 0) {
                    synchronized (this) {
                        sources = result.sources();
                        next = QualityQueryType.SAMPLES;
                    }
                } else if (writer) {
                    var sample = new QualityReadRequest(request.ruleId(), request.catalog(), request.schema(),
                            request.table(), request.tableId(), request.expression(), QualityQueryType.SAMPLES,
                            result.sources());
                    synchronized (this) {
                        cleanBase = () -> {
                            var checked = child.execute(sample, identity);
                            if (!checked.sources().equals(result.sources()) || checked.totalRows() != 0
                                    || checked.failedRows() != 0 || !checked.failingSamples().isEmpty()) {
                                throw new GovernanceQueryException("", "Write sample contradicts the committed count");
                            }
                        };
                    }
                }
            }
            return result;
        }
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
        var borrowed = new Borrowed(parent, OptionalLong.empty(), "", Optional.empty());
        return (request, identity) -> executeRead(request, identity, null, borrowed);
    }

    private QualityQueryResult executeRead(QualityReadRequest request,
            QualityExecutionIdentity identity, ScheduledQualityTerm term, Borrowed borrowed) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(identity, "identity");
        String sql = QualityReadSql.render(request);
        UserIdentity user = subject.require(request, identity, sql);
        String queryId = UUID.randomUUID().toString();
        QuerySession session = new QuerySession(queryId, Map.of(), user, identity.tenantId(),
                Optional.empty(), traces.capture(),
                new QuerySession.SourceSelection(QualityReadSnapshots.selectors(request), Map.of(), Map.of()),
                Map.of(),
                false, OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        long started = monotonicNanos.getAsLong();
        try {
            QuerySubmissionResult submission;
            if (borrowed != null) {
                Optional<ManualQualityRead> plan = borrowed.ruleRevision().isPresent()
                        ? Optional.of(new ManualPlan(borrowed, request, sql, session)) : Optional.empty();
                submission = queries.submitQualityRead(queryId, sql, session, borrowed.parent(), plan);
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
                ExecutionAnchor parent, Optional<ManualQualityRead> manual) {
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
                ExecutionAnchor parent, Optional<ManualQualityRead> manual) {
            return manager.submitQualityRead(queryId, sql, session, parent, manual);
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
