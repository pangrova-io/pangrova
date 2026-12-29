package org.pangrova.coordinator.query;

// behaviour: lineage.query-event-cardinality

import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.persistence.query.api.lineage.QueryLineageOutbox;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ManualQualityRead;
import org.pangrova.query.runtime.QueryManager;
import java.time.Instant;
import org.pangrova.query.runtime.QueryManagerContext;

import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.governance.api.lineage.LineageBackend;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.testinfra.SourceFreeQueryFixture.session;
import static org.pangrova.coordinator.testinfra.SourceFreeQueryFixture.withPolicies;

/**
 * Tests LineageEventEmitter integration with QueryManager.
 * Verifies lineage events are emitted on query FINISHED.
 */
class QueryManagerLineageTest {

    private LineageEventEmitter emitter;
    private QueryDispatcher orchestrator;

    @AfterEach
    void cleanup() {
        if (emitter != null) {
            emitter.close();
        }
    }

    @Test
    void durableDeliveryFailureKeepsTheOriginalTerminalUnderTheCleanupOwner() {
        var attempts = new java.util.ArrayList<QueryLineageFact>();
        var outbox = new QueryLineageOutbox() {
            private boolean interrupted = true;
            @Override public void append(QueryLineageFact fact) {
                attempts.add(fact);
                if (fact.phase() == LineageEventType.COMPLETE && interrupted) {
                    interrupted = false;
                    throw new IllegalStateException("append unconfirmed");
                }
            }
            @Override public java.util.Optional<Delivery> claim(String ns, java.time.Duration lease) {
                return java.util.Optional.empty();
            }
            @Override public void acknowledge(Delivery delivery) { throw new AssertionError(); }
            @Override public void release(Delivery delivery) { throw new AssertionError(); }
            @Override public long pendingCount() { return 0; }
        };
        emitter = new LineageEventEmitter(new CapturingLineageBackend(new CopyOnWriteArrayList<>()), outbox, "ns");
        var dispatcher = new QueryAuditDispatcher(null, emitter, buildOrchestrator(), null);
        var state = new QueryStateMachine(false, "analyst");
        var now = Instant.now();
        state.bindJournalGrant(new ExecutionAnchor("read", "coord", "inc", 7, now, now.plusSeconds(30)));
        var start = dispatcher.prepareSubmittedLineage("read", "SELECT 1", null, state);
        var request = new QueryAcceptanceRequest("analyst", "a".repeat(64), "b".repeat(64));
        var accepted = QueryAcceptance.pending(request, "read", QueryAcceptance.DEFAULT_RETENTION_MS);
        var event = new QueryStateEvent(JournalEventContext.create(now.toEpochMilli(), "coord"),
                "read", "SELECT 1", null, "QUEUED", start, accepted);
        var observations = new java.util.ArrayList<QueryStateEvent>();
        state.bindJournalPublisher(event, ignored -> true, observations::add, ignored -> { });
        state.toFinisher().run();
        var context = new QueryTerminalCleanup.Context("read", state, "done");
        var lifecycle = new QueryJournalLifecycle(new InMemoryQueryStateJournal(), dispatcher);
        assertThatThrownBy(() -> lifecycle.terminal(context)).hasMessage("append unconfirmed");
        lifecycle.terminal(context);
        var terminal = state.terminalLineage().orElseThrow();
        dispatcher.emitAuditCompleted("read", state);
        assertThat(observations).hasSize(2);
        assertThat(observations.get(0)).isSameAs(observations.get(1));
        assertThat(observations.get(0).lineage()).isSameAs(terminal);
        assertThat(attempts).containsExactly(start, terminal, terminal);
    }

    @Test
    void privateJournalRetainsObservedDataSetsWithoutAnExternalLineageEmitter() {
        var dispatcher = new QueryAuditDispatcher(null, null, buildOrchestrator(), null);
        var state = new QueryStateMachine(false, "analyst");
        var now = Instant.now();
        state.bindJournalGrant(new ExecutionAnchor("read", "coord", "inc", 7, now, now.plusSeconds(30)));
        var request = new QueryAcceptanceRequest("analyst", "a".repeat(64), "b".repeat(64));
        var accepted = QueryAcceptance.pending(request, "read", QueryAcceptance.DEFAULT_RETENTION_MS);
        var event = new QueryStateEvent(JournalEventContext.create(now.toEpochMilli(), "coord"),
                "read", "SELECT id FROM lake.sales.orders", null, "QUEUED", null, accepted);
        state.bindJournalPublisher(event, ignored -> true, ignored -> {
            throw new AssertionError("Collecting facts must not trigger a publication");
        }, ignored -> { throw new AssertionError("No exit"); });
        var dataset = new QueryLineageMetadata.Dataset("warehouse", "lake.sales.orders", List.of(),
                new SourceSnapshot("iceberg", "71"));
        state.bindLineageMetadata(new QueryLineageMetadata(List.of(dataset), List.of()));
        state.toFinisher().run();
        assertThat(dispatcher.terminalFact("another", state, QueryState.FINISHED)).isNull();
        assertThat(dispatcher.terminalFact("read", state, QueryState.FAILED)).isNull();
        var frozen = dispatcher.terminalFact("read", state, QueryState.FINISHED);
        assertThat(frozen.lineage().inputs()).containsExactly(dataset);
        assertThat(frozen.phase()).isEqualTo(LineageEventType.COMPLETE);
        assertThat(state.lineageStart()).isNull();
        assertThat(dispatcher.terminalFact("read", state, QueryState.FINISHED)).isSameAs(frozen);
        dispatcher.emitAuditCompleted("read", state);
    }

    @Test
    void completedManualChildRetainsItsOwnSnapshotWithoutPublishingLineage() {
        var dispatcher = new QueryAuditDispatcher(null, null, buildOrchestrator(), null);
        var now = Instant.now();
        var parent = new ExecutionAnchor("run", "coord", "inc", 7, now, now.plusSeconds(60));
        var grant = new ExecutionAnchor("count", "coord", "inc", 8, now, now.plusSeconds(30));
        var state = new QueryStateMachine(true, "analyst");
        state.bindJournalGrant(grant);
        state.journalEvent(QueryState.QUEUED, () -> new QueryStateEvent(
                JournalEventContext.create(now.toEpochMilli(), "coord"), "count", "SELECT COUNT(*) FROM lake.sales.orders",
                null, QueryState.QUEUED.name()));
        state.retainJournalOwnership();
        state.resolveOwnership(true);
        state.bindManualQualityRead(new ManualQualityRead() {
            @Override public ExecutionAnchor parent() { return parent; }
            @Override public void requireOriginal(String queryId, String sql, QuerySession session) {
                throw new AssertionError("Freezing a completed read cannot submit it again");
            }
        });
        var snapshot = new SourceSnapshot("iceberg", "71");
        var input = new QueryLineageMetadata.Dataset("warehouse", "lake.sales.orders", List.of(), snapshot);
        state.bindLineageMetadata(new QueryLineageMetadata(List.of(input), List.of()));
        assertThat(dispatcher.terminalFact("count", state, QueryState.FINISHED)).isNull();
        assertThat(state.terminalLineage()).isEmpty();
        state.toFinisher().run();
        assertThat(dispatcher.terminalFact("run", state, QueryState.FINISHED)).isNull();
        assertThat(dispatcher.terminalFact("count", state, QueryState.CANCELLED)).isNull();
        assertThat(state.terminalLineage()).isEmpty();
        assertThat(dispatcher.terminalFact("count", state, QueryState.FINISHED)).isNull();
        var fact = state.terminalLineage().orElseThrow();
        assertThat(fact.queryId()).isEqualTo("count");
        assertThat(fact.phase()).isEqualTo(LineageEventType.COMPLETE);
        assertThat(fact.lineage().inputs()).containsExactly(input);
        assertThat(dispatcher.terminalFact("count", state, QueryState.FINISHED)).isNull();
        assertThat(state.terminalLineage()).containsSame(fact);
    }

    @Test
    void noWorkerDoesNotEmitSuccessfulLineage() throws Exception {
        var capturedEvents = new CopyOnWriteArrayList<LineageEvent>();
        var backend = new CapturingLineageBackend(capturedEvents);
        emitter = new LineageEventEmitter(backend);

        QueryManager qm = buildQueryManagerWithLineage(emitter);
        QuerySession session = session("q-1");

        assertThatThrownBy(() -> qm.submitQuery("q-1", "SELECT 1 + 2", session))
                .isInstanceOf(NoAvailableWorkerException.class);
        emitter.close();

        assertThat(qm.getQueryState("q-1")).contains(QueryState.FAILED);
        assertThat(capturedEvents).extracting(LineageEvent::eventType)
                .containsExactly(LineageEventType.START, LineageEventType.FAIL);
    }

    @Test
    void missingGrantRejectsInternalWriteBeforeSideEffectsAndDrains() {
        var capturedEvents = new CopyOnWriteArrayList<LineageEvent>();
        emitter = new LineageEventEmitter(new CapturingLineageBackend(capturedEvents));
        var manager = buildQueryManagerWithLineage(emitter);
        var session = session("mat-refresh-no-grant");
        assertThatThrownBy(() -> manager.executeInternalWrite(session, "SELECT 1", context -> {
            throw new AssertionError("A local registration cannot authorize a scheduled write");
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining("execution owner");
        var state = manager.getStateMachine(session.queryId());
        assertThat(state.status().state()).isEqualTo(QueryState.FAILED);
        assertThat(state.status().drained()).isTrue();
        emitter.close();
        assertThat(capturedEvents).extracting(LineageEvent::eventType)
                .containsExactly(LineageEventType.START, LineageEventType.FAIL);
    }

    @Test
    @org.junit.jupiter.api.Tag("integration")
    void internalExecutionFailureBeforeDispatchPersistsLineageAndDrains() throws java.sql.SQLException {
        var capturedEvents = new CopyOnWriteArrayList<LineageEvent>();
        emitter = new LineageEventEmitter(new CapturingLineageBackend(capturedEvents));
        var session = session("mat-refresh-missing-catalog");
        var db = SharedPostgresContainer.migratedDataSource("lineage_internal");
        try (var owner = new HighAvailabilityCoordinationService(
                new InMemoryDistributedLease(), new JdbcExecutionAnchorStore(db));
                var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 10, 16, 24, 1024))) {
            var manager = buildQueryManagerWithLineage(emitter, journal);
            owner.start("lineage-local");
            manager.setLocalCoordinatorId("lineage-local");
            orchestrator.setOwnershipTracking(owner, "lineage-local");
            var observed = new java.util.concurrent.atomic.AtomicReference<QueryStateMachine>();
            String sql = "SELECT id FROM unavailable.default.source";
            assertThatThrownBy(() -> manager.executeInternalWrite(session, sql, context -> {
                var state = context.stateMachine();
                observed.set(state);
                assertThat(state.getState()).isEqualTo(QueryState.PLANNING);
                assertThat(state.getAuditPrincipal()).isEqualTo(session.userIdentity().principal());
                assertThat(state.lineageStart().sql()).isEqualTo(sql);
                assertThat(state.journalGrant().executionId()).isEqualTo(session.queryId());
                throw new IllegalStateException("Catalog is unavailable");
            })).isInstanceOf(IllegalStateException.class).hasMessage("Catalog is unavailable");
            assertThat(observed.get().status().state()).isEqualTo(QueryState.FAILED);
            assertThat(observed.get().status().drained()).isTrue();
        }
        emitter.close();
        assertThat(capturedEvents).extracting(LineageEvent::eventType)
                .containsExactly(LineageEventType.START, LineageEventType.FAIL);
    }

    @Test
    void nullLineageEmitterDoesNotChangeDispatchFailure() {
        QueryManager qm = buildQueryManagerWithoutLineage();
        QuerySession session = session("q-2");

        assertThatThrownBy(() -> qm.submitQuery("q-2", "SELECT 42", session))
                .isInstanceOf(NoAvailableWorkerException.class);
        assertThat(qm.getQueryState("q-2")).contains(QueryState.FAILED);
    }

    @Test
    void constantQueryHasEmptySourceAndTargetTables() throws Exception {
        var capturedEvents = new CopyOnWriteArrayList<LineageEvent>();
        var backend = new CapturingLineageBackend(capturedEvents);
        emitter = new LineageEventEmitter(backend);

        QueryManager qm = buildQueryManagerWithLineage(emitter);
        QuerySession session = session("q-3");

        assertThatThrownBy(() -> qm.submitQuery("q-3", "SELECT 1", session))
                .isInstanceOf(NoAvailableWorkerException.class);
        emitter.close();
        assertThat(capturedEvents).extracting(LineageEvent::eventType)
                .containsExactly(LineageEventType.START, LineageEventType.FAIL);
        assertThat(capturedEvents).allSatisfy(event -> {
            assertThat(event.inputDatasets()).isEmpty();
            assertThat(event.outputDatasets()).isEmpty();
        });
    }

    private QueryManager buildQueryManagerWithLineage(LineageEventEmitter lineageEmitter) {
        return buildQueryManagerWithLineage(lineageEmitter, new InMemoryQueryStateJournal());
    }

    private QueryManager buildQueryManagerWithLineage(LineageEventEmitter lineageEmitter, QueryStateJournal journal) {
        orchestrator = buildOrchestrator();
        var audit = org.pangrova.coordinator.query.QueryManagerCollaborators.audit(
                null, null, lineageEmitter, orchestrator, null);
        return new QueryManager(new QueryManagerContext(orchestrator, TestObservability.TRACING,
                null, null,
                org.pangrova.coordinator.query.QueryManagerCollaborators.admission(null, null),
                audit,
                org.pangrova.coordinator.query.QueryManagerCollaborators.journal(
                        journal, audit),
                null,
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory()));
    }

    private QueryManager buildQueryManagerWithoutLineage() {
        orchestrator = buildOrchestrator();
        return new QueryManager(QueryManagerTestContexts.minimal(orchestrator, TestObservability.TRACING));
    }

    private static QueryDispatcher buildOrchestrator() {
        SqlCompiler compiler = new SqlCompiler(
                new PangrovaPlanner(), new SubstraitConverter(),
                new SubstraitPlanSerializer());
        TaskScheduler scheduler = new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty());
        WorkerManager wm = new WorkerManager(20_000, 60_000, new org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry());
        return new QueryDispatcher(
                withPolicies(QueryDispatcherContext.withDefaults(
                        compiler, null, null, null, new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING), scheduler, wm,
                        new CoordinatorTaskTracker(), null, null, null, 0L)),
                null, null);
    }

    static class CapturingLineageBackend implements LineageBackend {
        private final List<LineageEvent> captured;

        CapturingLineageBackend(List<LineageEvent> captured) {
            this.captured = captured;
        }

        @Override
        public void send(LineageEvent event) {
            captured.add(event);
        }

        @Override
        public void close() {}
    }
}
