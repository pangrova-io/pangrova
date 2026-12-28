package org.pangrova.server.coordinator.governance;

import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.security.memory.tenant.InMemoryTenantStore;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityRead;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.transport.client.ResultCursor;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorQualityQueryRunnerTest {

    private static final UUID TABLE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final Map<String, SourceSnapshot> SOURCES =
            Map.of("catalog.schema.orders", new SourceSnapshot("iceberg", "71"));
    private static final String TENANT = "tenant-a";
    private static final ResultEndpoint ENDPOINT = new ResultEndpoint("worker", 9091, "ticket", "grpc");

    private InMemoryTenantStore store;
    private TenantResolver tenants;
    private FakeGateway gateway;
    private FakeCursor cursor;
    private CoordinatorQualityQueryRunner runner;

    @BeforeEach
    void setUp() {
        store = new InMemoryTenantStore();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        store.createTenant(new Tenant(TENANT, "Tenant A", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, Map.of(), Instant.EPOCH, "test"));
        store.addUserToTenant(TENANT, "quality-user", TenantRole.MEMBER);
        tenants = new TenantResolver(store);
        gateway = new FakeGateway();
        cursor = new FakeCursor(List.of(countColumn("total_rows"), countColumn("failed_rows")),
                List.of(List.of(5L, 2L)));
        runner = new CoordinatorQualityQueryRunner(gateway, tenants,
                new OtelExecutionTraceContextFactory(), (endpoint, deadline) -> cursor,
                Duration.ofSeconds(5), request -> {},
                Clock.fixed(Instant.parse("2026-12-17T00:00:00Z"), ZoneOffset.UTC),
                System::nanoTime);
    }

    @Test
    void successfulCountKeepsItsActualDispatchedSource() {
        cursor = new FakeCursor(List.of(countColumn("total_rows"), countColumn("failed_rows")),
                List.of(List.of(5L, 0L)));
        var result = runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT));
        assertThat(result.failedRows()).isZero();
        assertThat(result.sources()).isEqualTo(SOURCES);
    }

    @Test
    void countsQueryRunsThroughOrdinaryQueryPipelineAndReadsWorkerResult() {
        QualityQueryResult result = runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT));

        assertThat(result.totalRows()).isEqualTo(5);
        assertThat(result.failedRows()).isEqualTo(2);
        assertThat(result.sources()).isEqualTo(SOURCES);
        assertThat(gateway.sql).contains("COUNT(*) AS \"total_rows\"", "IS NOT TRUE",
                "\"catalog\".\"schema\".\"orders\"");
        assertThat(gateway.session.userIdentity().principal()).isEqualTo("quality-user");
        assertThat(gateway.session.tenantId()).isEqualTo(TENANT);
        assertThat(cursor.closed).isTrue();
    }

    @Test
    void readyRunningStreamIsConsumedBeforeWaitingForFinished() {
        gateway.state = QueryState.RUNNING;
        gateway.streamPublished = true;
        cursor.onClose = () -> gateway.state = QueryState.FINISHED;
        var ticks = new java.util.concurrent.atomic.AtomicLong();
        runner = new CoordinatorQualityQueryRunner(gateway, tenants, new OtelExecutionTraceContextFactory(),
                (endpoint, deadline) -> cursor, Duration.ofSeconds(1), request -> {}, Clock.systemUTC(),
                () -> ticks.addAndGet(100_000_000L));

        var result = runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT));

        assertThat(result.totalRows()).isEqualTo(5);
        assertThat(cursor.closed).isTrue();
        assertThat(gateway.state).isEqualTo(QueryState.FINISHED);
        assertThat(gateway.cancelled).isNull();
    }

    @Test
    void finishedStreamWaitsForItsOriginalPhysicalRetirement() {
        gateway.state = QueryState.RUNNING;
        gateway.streamPublished = true;
        gateway.retired = false;
        gateway.retireAfterChecks = 3;
        cursor.onClose = () -> gateway.state = QueryState.FINISHED;

        var result = runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT));

        assertThat(result.totalRows()).isEqualTo(5);
        assertThat(gateway.retirementChecks).isEqualTo(3);
        assertThat(gateway.retired).isTrue();
        assertThat(gateway.cancelled).isNull();
    }

    @Test
    void finishedButUnretiredQueryCannotOutliveTheOriginalBudget() {
        gateway.state = QueryState.RUNNING;
        gateway.streamPublished = true;
        gateway.retired = false;
        cursor.onClose = () -> gateway.state = QueryState.FINISHED;
        var ticks = new java.util.concurrent.atomic.AtomicLong();
        runner = new CoordinatorQualityQueryRunner(gateway, tenants, new OtelExecutionTraceContextFactory(),
                (endpoint, deadline) -> cursor, Duration.ofSeconds(1), request -> {}, Clock.systemUTC(),
                () -> ticks.addAndGet(100_000_000L));

        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT)))
                .isInstanceOf(GovernanceQueryException.class).hasMessageContaining("timed out");
        assertThat(cursor.closed).isTrue();
        assertThat(gateway.retired).isFalse();
        assertThat(gateway.cancelled).isEqualTo(gateway.queryId);
    }

    @Test
    void terminalFailureAfterStreamConsumptionCannotBecomeAQualityResult() {
        gateway.state = QueryState.RUNNING;
        gateway.streamPublished = true;
        cursor.onClose = () -> {
            gateway.state = QueryState.FAILED;
            gateway.failure = Optional.of(new QueryFailure("QUERY-0001", "INTERNAL_ERROR", "native drain failed", null));
        };

        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT)))
                .isInstanceOf(GovernanceQueryException.class).hasMessageContaining("native drain failed");
        assertThat(cursor.closed).isTrue();
    }

    @Test
    void consumedStreamStillNeedsTerminalSuccessWithinTheOriginalBudget() {
        gateway.state = QueryState.RUNNING;
        gateway.streamPublished = true;
        var ticks = new java.util.concurrent.atomic.AtomicLong();
        runner = new CoordinatorQualityQueryRunner(gateway, tenants, new OtelExecutionTraceContextFactory(),
                (endpoint, deadline) -> cursor, Duration.ofSeconds(1), request -> {}, Clock.systemUTC(),
                () -> ticks.addAndGet(100_000_000L));

        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT)))
                .isInstanceOf(GovernanceQueryException.class).hasMessageContaining("timed out");
        assertThat(cursor.closed).isTrue();
        assertThat(gateway.cancelled).isEqualTo(gateway.queryId);
    }

    @Test
    void scheduledPlanRejectsSubstitutionOfTheRenderedReadOrOriginalIdentity() {
        var term = new ScheduledQualityTerm("leader-boot", 2L);
        var request = request("amount > 0", QualityQueryType.SAMPLES);
        cursor = new FakeCursor(List.of(column("id")), List.of(List.of(1L)));
        runner.forScheduledTerm(term).execute(request, new QualityExecutionIdentity("quality-user", TENANT));
        var original = gateway.read;
        var session = gateway.session;
        String sql = gateway.sql;
        String id = gateway.queryId;
        String raw = CoordinatorQualityQueryRunner.requireScheduledRead(original, id, sql,
                session.withTraceContext(new OtelExecutionTraceContextFactory().capture()));
        assertThat(raw).matches("[0-9a-f]{64}");
        assertThat(raw).isEqualTo(ScheduledQualityFingerprint.of(term, request, sql, session));
        assertThatThrownBy(() -> CoordinatorQualityQueryRunner.requireScheduledRead(() -> term, id, sql, session))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CoordinatorQualityQueryRunner.requireScheduledRead(original, id, "SELECT 1", session))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CoordinatorQualityQueryRunner.requireScheduledRead(original, "other", sql, session))
                .isInstanceOf(IllegalArgumentException.class);
        for (var changed : List.of(session.withQueryId("other"), session.withTenantId("other"),
                session.withUserIdentity(new UserIdentity("other", java.util.Set.of(), Map.of(), Instant.EPOCH)),
                session.withSourceSnapshots(Map.of("catalog.schema.orders", 72L)),
                session.withSourceSnapshots(Map.of()))) {
            assertThatThrownBy(() -> CoordinatorQualityQueryRunner.requireScheduledRead(original, id, sql, changed))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var otherRule = new QualityReadRequest(request.ruleId() + 1, request.catalog(), request.schema(),
                request.table(), request.tableId(), request.expression(), request.type(), request.sources());
        assertThat(ScheduledQualityFingerprint.of(term, otherRule, sql, session)).isNotEqualTo(raw);
        assertThatThrownBy(() -> new QualityReadRequest(0, request.catalog(), request.schema(), request.table(),
                request.tableId(), request.expression(), request.type(), request.sources()))
                .isInstanceOf(IllegalArgumentException.class);
        var replacement = new QualityReadRequest(17L, request.catalog(), request.schema(), request.table(),
                new UUID(0, 2), request.expression(), request.type(), request.sources());
        var changedSource = new QualityReadRequest(17L, request.catalog(), request.schema(), request.table(),
                TABLE_ID, request.expression(), request.type(),
                Map.of("catalog.schema.orders", new SourceSnapshot("paimon", "71")));
        assertThat(ScheduledQualityFingerprint.of(term, replacement, sql, session)).isNotEqualTo(raw);
        assertThat(ScheduledQualityFingerprint.of(term, changedSource, sql, session)).isNotEqualTo(raw);
        assertThat(ScheduledQualityFingerprint.of(new ScheduledQualityTerm("leader-boot", 3), request, sql, session))
                .isNotEqualTo(raw);
    }

    @Test
    void journalRequiresTheInstalledSchedulerAndTheOriginalAnchorBeforeAnyWrite() {
        var term = new ScheduledQualityTerm("leader-boot", 2L);
        runner.forScheduledTerm(term).execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT));
        var journal = new org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal();
        var local = org.pangrova.coordinator.query.QueryManagerCollaborators.journal(journal, null);
        var scheduled = org.pangrova.coordinator.query.QueryManagerCollaborators.scheduledQualityJournal(
                journal, null, CoordinatorQualityQueryRunner::requireScheduledRead);
        String id = gateway.queryId;
        var state = new org.pangrova.query.lifecycle.QueryStateMachine();
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                id, "owner", "boot", 1, Instant.EPOCH, Instant.ofEpochSecond(30));
        assertThatThrownBy(() -> local.queuedScheduledQuality(id, gateway.sql, gateway.session,
                state, anchor, gateway.read)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> scheduled.queuedScheduledQuality(id, gateway.sql, gateway.session,
                state, anchor, () -> term)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> scheduled.queuedScheduledQuality("other", gateway.sql, gateway.session,
                state, anchor, gateway.read)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("anchor");
        assertThat(journal.latestQueryEvent(id)).isEmpty();
        assertThat(state.hasJournalOwnership()).isFalse();
    }

    @Test
    void scheduledOccurrenceCarriesTheSameTermForCountAndSampleWhileOrdinaryStaysUnfenced() {
        var term = new ScheduledQualityTerm("leader-boot", 2L);
        var identity = new QualityExecutionIdentity("quality-user", TENANT);
        var scheduled = runner.forScheduledTerm(term);
        scheduled.execute(request("amount > 0", QualityQueryType.COUNTS), identity);
        // Use the same scheduled caller but a fresh cursor for the sample query.
        cursor = new FakeCursor(List.of(column("id")), List.of(List.of(1L)));
        scheduled.execute(request("amount > 0", QualityQueryType.SAMPLES), identity);
        assertThat(gateway.terms).containsExactly(term, term);
        assertThat(gateway.session.sourceSnapshots()).containsExactlyEntriesOf(Map.of("catalog.schema.orders", 71L));
        assertThat(gateway.ordinary).isZero();

        cursor = new FakeCursor(List.of(countColumn("total_rows"), countColumn("failed_rows")),
                List.of(List.of(5L, 2L)));
        runner.execute(request("amount > 0", QualityQueryType.COUNTS), identity);
        assertThat(gateway.terms).containsExactly(term, term);
        assertThat(gateway.ordinary).isOne();
    }

    @Test
    void samplesQueryReturnsBoundedRowsAsStringsAndNulls() {
        cursor = new FakeCursor(List.of(column("id"), column("label")),
                List.of(List.of(1L, "bad"), java.util.Arrays.asList(2L, null)));
        runner = new CoordinatorQualityQueryRunner(gateway, tenants,
                new OtelExecutionTraceContextFactory(), (endpoint, deadline) -> cursor,
                Duration.ofSeconds(5), request -> {},
                Clock.fixed(Instant.parse("2026-12-17T00:00:00Z"), ZoneOffset.UTC),
                System::nanoTime);

        QualityQueryResult result = runner.execute(request("label = 'ok'", QualityQueryType.SAMPLES),
                new QualityExecutionIdentity("quality-user", TENANT));

        assertThat(result.failingSamples()).containsExactly(
                List.of("1", "bad"), java.util.Arrays.asList("2", null));
        assertThat(result.totalRows()).isEqualTo(2);
        assertThat(result.failedRows()).isEqualTo(2);
        assertThat(result.sources()).isEqualTo(SOURCES);
    }

    @Test
    void missingOrNonNumericSampleSelectorsFailBeforeSubmission() {
        for (var sources : List.of(Map.<String, SourceSnapshot>of(),
                Map.of("catalog.schema.orders", new SourceSnapshot("iceberg", "current")),
                Map.of("catalog.schema.other", new SourceSnapshot("iceberg", "71")))) {
            var sample = new QualityReadRequest(17L, "catalog", "schema", "orders", TABLE_ID, "amount > 0",
                    QualityQueryType.SAMPLES, sources);
            assertThatThrownBy(() -> runner.execute(sample, new QualityExecutionIdentity("quality-user", TENANT)))
                    .isInstanceOf(GovernanceQueryException.class);
        }
        assertThat(gateway.ordinary).isZero();
    }

    @Test
    void sampleCannotReportRowsFromAnotherDispatchedSnapshot() {
        gateway.observed = Map.of("catalog.schema.orders", new SourceSnapshot("iceberg", "72"));
        cursor = new FakeCursor(List.of(column("id")), List.of(List.of(1L)));
        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.SAMPLES),
                new QualityExecutionIdentity("quality-user", TENANT)))
                .isInstanceOf(GovernanceQueryException.class).hasMessageContaining("revisions differ");
        assertThat(gateway.session.sourceSnapshots()).containsEntry("catalog.schema.orders", 71L);
    }

    @Test
    void countDecodingRejectsFractionOverflowNegativeAndFloatingPointValues() {
        for (Number invalid : List.of(new java.math.BigDecimal("1.5"),
                new java.math.BigDecimal("9223372036854775808"), -1L, 5.0)) {
            cursor = new FakeCursor(List.of(countColumn("total_rows"), countColumn("failed_rows")),
                    List.of(List.of(invalid, 0L)));
            assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                    new QualityExecutionIdentity("quality-user", TENANT)))
                    .isInstanceOf(GovernanceQueryException.class);
            assertThat(cursor.closed).isTrue();
        }
    }

    @Test
    void replacedTargetTableIdentityIsRejectedBeforeAnyQueryIsSubmitted() {
        runner = new CoordinatorQualityQueryRunner(gateway, tenants,
                new OtelExecutionTraceContextFactory(), (endpoint, deadline) -> cursor,
                Duration.ofSeconds(5), request -> {
                    throw new org.pangrova.security.api.exception.AccessDeniedException(
                            "Quality rule target table identity changed before execution");
                },
                Clock.systemUTC(), System::nanoTime);

        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT)))
                .isInstanceOf(GovernanceQueryException.class)
                .hasMessageContaining("target table identity changed");
        assertThat(gateway.sql).isNull();
    }

    @Test
    void tenantMismatchIsRejectedBeforeAnyQueryIsSubmitted() {
        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", "tenant-b")))
                .isInstanceOf(GovernanceQueryException.class)
                .hasMessageContaining("tenant");
        assertThat(gateway.sql).isNull();
    }

    @Test
    void failedQueryReportsItsTerminalFailure() {
        gateway.state = QueryState.FAILED;
        gateway.failure = Optional.of(new QueryFailure("QUERY-0001", "USER_ERROR", "column missing", null));

        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT)))
                .isInstanceOf(GovernanceQueryException.class)
                .hasMessageContaining("column missing");
    }

    @Test
    void runningQueryTimesOutAndCancelsItsExactQuery() {
        gateway.state = QueryState.RUNNING;
        var ticks = new java.util.concurrent.atomic.AtomicLong();
        runner = new CoordinatorQualityQueryRunner(gateway, tenants,
                new OtelExecutionTraceContextFactory(), (endpoint, deadline) -> cursor,
                Duration.ofNanos(1L), request -> {}, Clock.systemUTC(), ticks::incrementAndGet);

        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT)))
                .isInstanceOf(GovernanceQueryException.class)
                .hasMessageContaining("timed out");
        assertThat(gateway.cancelled).isEqualTo(gateway.queryId);
    }

    @Test
    void finishedQueryCannotExtendAnExpiredResultReadBudget() {
        var ticks = new java.util.concurrent.atomic.AtomicLong();
        runner = new CoordinatorQualityQueryRunner(gateway, tenants, new OtelExecutionTraceContextFactory(),
                (endpoint, deadline) -> { throw new AssertionError("Expired budget reached the result transport"); },
                Duration.ofNanos(1L), request -> {}, Clock.systemUTC(), ticks::incrementAndGet);
        assertThatThrownBy(() -> runner.execute(request("amount > 0", QualityQueryType.COUNTS),
                new QualityExecutionIdentity("quality-user", TENANT)))
                .isInstanceOf(GovernanceQueryException.class).hasMessageContaining("timed out");
        assertThat(gateway.cancelled).isEqualTo(gateway.queryId);
    }

    @Test
    void cancellationFailureRemainsVisibleBesideTheOriginalTimeout() {
        gateway.state = QueryState.RUNNING;
        gateway.cancellationFailure = new IllegalStateException("Cancellation unavailable");
        var ticks = new java.util.concurrent.atomic.AtomicLong();
        runner = new CoordinatorQualityQueryRunner(gateway, tenants,
                new OtelExecutionTraceContextFactory(), (endpoint, deadline) -> cursor,
                Duration.ofNanos(1L), request -> {}, Clock.systemUTC(), ticks::incrementAndGet);
        var failure = org.assertj.core.api.Assertions.catchThrowable(() -> runner.execute(
                request("amount > 0", QualityQueryType.COUNTS), new QualityExecutionIdentity("quality-user", TENANT)));
        assertThat(failure).isInstanceOf(GovernanceQueryException.class).hasMessageContaining("timed out");
        assertThat(failure.getSuppressed()).containsExactly(gateway.cancellationFailure);
    }

    @Test
    void installableExecutorFailsClosedUntilInstalledAndDelegatesAfterwards() {
        var executor = new CoordinatorQualityRuleExecutor();
        var rule = new DataQualityRule(7L, "positive", "catalog", "schema", "orders", "amount > 0",
                Severity.ERROR, "msg", true, null, Instant.EPOCH, Instant.EPOCH,
                new QualityExecutionIdentity("quality-user", TENANT), TABLE_ID);

        assertThatThrownBy(() -> executor.execute(rule))
                .isInstanceOf(GovernanceQueryException.class)
                .hasMessageContaining("no authorized data-plane quality query runner");

        executor.install(captured -> new QualityCheckResult(1L, captured.ruleId(), captured.ruleName(),
                captured.tableName(), captured.severity(), Instant.now(), true, 5L, 0L, 1L, null,
                captured.tableId()));

        assertThat(executor.isInstalled()).isTrue();
        assertThat(executor.execute(rule).passed()).isTrue();
        assertThatThrownBy(() -> executor.install(captured -> null))
                .isInstanceOf(IllegalStateException.class);
    }

    private static QualityReadRequest request(String expression, QualityQueryType type) {
        return new QualityReadRequest(17L, "catalog", "schema", "orders", TABLE_ID, expression, type,
                type == QualityQueryType.SAMPLES ? SOURCES : Map.of());
    }

    private static ColumnDescriptor countColumn(String name) {
        return new ColumnDescriptor(name, Types.BIGINT, "BIGINT", 0, 0, true,
                Optional.empty(), Optional.empty());
    }

    private static ColumnDescriptor column(String name) {
        return new ColumnDescriptor(name, Types.OTHER, "VARCHAR", 0, 0, true,
                Optional.empty(), Optional.empty());
    }

    private static final class FakeGateway implements CoordinatorQualityQueryRunner.QueryGateway {
        Map<String, SourceSnapshot> observed = SOURCES;

        @Override
        public Map<String, SourceSnapshot> sources(String queryId, QualityReadRequest request,
                QualityQueryResult result) {
            return observed;
        }

        QueryState state = QueryState.FINISHED;
        Optional<QueryFailure> failure = Optional.empty();
        String sql;
        String queryId;
        QuerySession session;
        String cancelled;
        RuntimeException cancellationFailure;
        boolean streamPublished;
        boolean retired = true;
        int retireAfterChecks;
        int retirementChecks;
        int ordinary;
        ScheduledQualityRead read;
        final List<ScheduledQualityTerm> terms = new ArrayList<>();

        @Override
        public QuerySubmissionResult submit(String queryId, String sql, QuerySession session) {
            ordinary++;
            return capture(queryId, sql, session);
        }

        @Override
        public QuerySubmissionResult submitScheduled(String queryId, String sql, QuerySession session,
                ScheduledQualityRead read) {
            terms.add(read.term());
            this.read = read;
            return capture(queryId, sql, session);
        }

        private QuerySubmissionResult capture(String queryId, String sql, QuerySession session) {
            this.queryId = queryId;
            this.sql = sql;
            this.session = session;
            return new QuerySubmissionResult(queryId, QueryState.RUNNING, ResultDisposition.PENDING,
                    null, List.of(), null, null);
        }

        @Override public Optional<QueryState> state(String queryId) { return Optional.of(state); }
        @Override public boolean drained(String queryId) {
            retirementChecks++;
            if (retireAfterChecks > 0 && retirementChecks >= retireAfterChecks) retired = true;
            return retired;
        }
        @Override public Optional<ResultEndpoint> endpoint(String queryId) {
            return streamPublished || state == QueryState.FINISHED ? Optional.of(ENDPOINT) : Optional.empty();
        }
        @Override public Optional<QueryFailure> failure(String queryId) { return failure; }
        @Override public boolean cancel(String queryId) {
            cancelled = queryId;
            if (cancellationFailure != null) throw cancellationFailure;
            return true;
        }
    }

    private static final class FakeCursor implements ResultCursor {
        private final List<ColumnDescriptor> columns;
        private final List<List<Object>> rows;
        private int index = -1;
        private boolean closed;
        private Runnable onClose = () -> { };

        FakeCursor(List<ColumnDescriptor> columns, List<List<Object>> rows) {
            this.columns = columns;
            this.rows = new ArrayList<>(rows);
        }

        @Override public List<ColumnDescriptor> columns() { return columns; }

        @Override
        public boolean next() {
            if (index + 1 >= rows.size()) {
                index = rows.size();
                return false;
            }
            index++;
            return true;
        }

        @Override public Object value(int column) { return rows.get(index).get(column); }
        @Override public void close() {
            closed = true;
            onClose.run();
        }
    }
}
