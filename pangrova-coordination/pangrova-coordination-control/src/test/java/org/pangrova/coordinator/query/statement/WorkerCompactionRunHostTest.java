package org.pangrova.coordinator.query.statement;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.query.task.TaskStatusReceiverContext;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.testinfra.QueryControlPlaneFixture;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.persistence.table.memory.maintenance.InMemoryTableControlMaintenanceStore;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.maintenance.TableControlMaintenanceService;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

class WorkerCompactionRunHostTest {
    @Test
    void noRewriteReopensOriginalOwnedRunThenRetiresBothAuthorities() {
        var leases = new InMemoryDistributedLease();
        var anchors = new InMemoryExecutionAnchorStore();
        var history = new TableControlMaintenanceService(new InMemoryTableControlMaintenanceStore());
        var pages = new EmptyPageAuthority();
        var calls = new AtomicInteger();
        try (var control = new QueryControlPlaneFixture();
                var coordination = new HighAvailabilityCoordinationService(leases,
                        new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000), anchors);
                var journal = new InMemoryQueryStateJournal()) {
            coordination.start("coordinator");
            var receiver = new TaskStatusReceiver(TaskStatusReceiverContext.withoutSpeculation(
                    control.queries(), control.tracker(), control.workers(), new InMemoryWriteCommitJournal()));
            var coordinator = new WorkerCompactionCoordinator(unused(TaskDispatcher.class), journal,
                    unused(RecoveredTaskDrainJournal.class), unused(CompactionWorkerTaskAuthority.class),
                    pages, control.tracker(), receiver, unused(WorkerSelector.class),
                    (worker, security, work) -> { throw new AssertionError("No group needs a Worker"); },
                    coordination::getCurrentEpoch, Clock.systemUTC());
            var budget = new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096);
            var limits = new WorkerCompactionRunHost.Limits(budget, Duration.ofSeconds(30), 2, 2,
                    Duration.ofMillis(100), Duration.ofMillis(1));
            var authorities = new WorkerCompactionRunHost.Authorities(coordination, leases, history, "coordinator");
            var owner = new ControlledTableMaintenance(new CatalogRegistry(memoryTableStores(), null),
                    history, leases, "coordinator", new OtelExecutionTraceContextFactory());
            try (var discarded = new WorkerCompactionRunHost(coordinator, authorities, target -> Optional.of(limits),
                    Clock.systemUTC(), Duration.ofSeconds(5), 1)) {
                discarded.close();
                assertThatThrownBy(() -> owner.installWorkerCompaction(discarded))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot be installed");
            }
            try (var host = new WorkerCompactionRunHost(coordinator, authorities, target -> Optional.of(limits),
                    Clock.systemUTC(), Duration.ofSeconds(5), 1)) {
                var target = target(history, calls);
                var firstVisitorActive = new AtomicBoolean(true);
                var firstVisit = new WorkerCompactionRunHost.Target(target.table(), target.operation(), target.mode(),
                        target.version(), target.physical(), target.catalog(), target.security(), target.connector(),
                        () -> {
                            if (!firstVisitorActive.get()) throw new IllegalStateException("First visitor expired");
                        });
                assertThat(host.qualifiesForScheduling(target)).isFalse();
                assertThatThrownBy(() -> host.execute(target))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("report route is not installed");
                assertThat(history.findPendingWorkerCompaction(target.table().tableId())).isEmpty();
                assertThat(leases.currentHolder("table-maintenance:" + target.table().tableId())).isEmpty();
                owner.installWorkerCompaction(host);
                assertThat(host.qualifiesForScheduling(target)).isTrue();
                assertThat(history.findPendingWorkerCompaction(target.table().tableId())).isEmpty();
                assertThat(leases.currentHolder("table-maintenance:" + target.table().tableId())).isEmpty();
                assertThat(calls).hasValue(0);
                assertThatThrownBy(() -> owner.installWorkerCompaction(host))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("execution owner");
                try (var competitor = new WorkerCompactionRunHost(coordinator, authorities,
                        unusedTarget -> Optional.of(limits), Clock.systemUTC(), Duration.ofSeconds(5), 1)) {
                    var other = new ControlledTableMaintenance(new CatalogRegistry(memoryTableStores(), null),
                            history, leases, "coordinator", new OtelExecutionTraceContextFactory());
                    assertThatThrownBy(() -> other.installWorkerCompaction(competitor))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("report owner");
                    assertThatThrownBy(() -> competitor.execute(target))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("report route");
                    // Failed report installation did not publish an execution owner on the competing route.
                    other.setCompactionPageAuthority(pages);
                }
                assertThatThrownBy(() -> host.execute(firstVisit))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("metadata unavailable");
                firstVisitorActive.set(false);
                var first = history.findPendingWorkerCompaction(target.table().tableId()).orElseThrow();
                var fence = anchors.current(first.runId().toString()).orElseThrow();
                assertThat(first.state()).isEqualTo(MaintenanceRunState.RUNNING);
                assertThat(leases.currentHolder("table-maintenance:" + target.table().tableId())).isPresent();

                var result = host.execute(target).orElseThrow();
                assertThat(result.run().runId()).isEqualTo(first.runId());
                assertThat(result.run().state()).isEqualTo(MaintenanceRunState.SKIPPED);
                assertThat(result.run().versionAfter()).isEqualTo("source-1");
                assertThat(result.statistics()).hasValueSatisfying(statistics -> {
                    assertThat(statistics.pages()).isEqualTo(1);
                    assertThat(statistics.groups()).isZero();
                });
                assertThat(result.publication()).hasValueSatisfying(publication -> {
                    assertThat(publication.inputFilesReplaced()).isZero();
                    assertThat(publication.outputFilesPublished()).isZero();
                });
                assertThat(calls).hasValue(2);
                assertThat(pages.issues).isEqualTo(1);
                assertThat(history.findPendingWorkerCompaction(target.table().tableId())).isEmpty();
                assertThat(anchors.current(fence.executionId())).isEmpty();
                assertThat(leases.currentHolder("table-maintenance:" + target.table().tableId())).isEmpty();
            }
        }
    }

    @Test
    void recordedPlanningPersistsTheInitialOwnerBoundBeforeOpeningThePlanner() {
        WorkerCompactionRunHost.RecordedPlanner planner = (request, current) -> {
            current.run();
            throw new IllegalStateException("planner stopped after admission");
        };
        try (var fixture = new HostFixture(Clock.systemUTC(), Optional.of(planner))) {
            var ordinary = target(fixture.history, new AtomicInteger(), true, false);
            var catalog = ordinary.catalog().toBuilder().setConfigurationFingerprint(
                    org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[] {1})).build();
            var candidate = new WorkerCompactionRunHost.Target(ordinary.table(), ordinary.operation(),
                    ordinary.mode(), ordinary.version(), ordinary.physical(), catalog,
                    ordinary.security(), ordinary.connector(), true, () -> {});
            assertThatThrownBy(() -> fixture.host.execute(candidate))
                    .hasMessage("planner stopped after admission");
            var pending = fixture.history.findPendingWorkerCompaction(candidate.table().tableId()).orElseThrow();
            var owner = fixture.coordination.requireExecutionAnchor(pending.runId().toString());
            var admitted = WorkerCompactionRunAdmission.reopen(pending).deadline();
            assertThat(admitted).isAfter(owner.acquiredAt()).isBeforeOrEqualTo(owner.expiresAt());
            assertThat(admitted).isBeforeOrEqualTo(owner.acquiredAt().plusSeconds(5));
        }
    }

    @Test
    void optionalCandidateWithoutOriginalRecordedPlannerKeepsTheGuardedConnectorPath() {
        try (var fixture = new HostFixture()) {
            var ordinary = target(fixture.history, new AtomicInteger(), true, false);
            var candidate = new WorkerCompactionRunHost.Target(ordinary.table(), ordinary.operation(),
                    ordinary.mode(), ordinary.version(), ordinary.physical(), ordinary.catalog(),
                    ordinary.security(), run -> {
                        throw new AssertionError("Optional candidate must not substitute a local planner");
                    }, true, () -> {});
            assertThat(fixture.host.qualifiesForScheduling(candidate)).isFalse();
            assertThat(fixture.host.execute(candidate)).isEmpty();
            assertThat(fixture.history.findPendingWorkerCompaction(ordinary.table().tableId())).isEmpty();
            assertThat(fixture.leases.currentHolder("table-maintenance:" + ordinary.table().tableId())).isEmpty();
        }
    }

    @Test
    void hostRefusesAFormatThatCannotSettleItsOwnDurableNoRewriteTerminal() {
        try (var fixture = new HostFixture()) {
            var qualified = target(fixture.history, new AtomicInteger(), true, false);
            var unsupported = new WorkerCompactionRunHost.Target(qualified.table(), qualified.operation(),
                    qualified.mode(), qualified.version(), qualified.physical(), qualified.catalog(),
                    qualified.security(),
                    target(fixture.history, new AtomicInteger(), false, false).connector(), () -> {});
            assertThatThrownBy(() -> fixture.host.execute(unsupported))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("settles its durable no-rewrite terminal");
            var pending = fixture.history.findPendingWorkerCompaction(qualified.table().tableId()).orElseThrow();
            assertThat(pending.state()).isEqualTo(MaintenanceRunState.RUNNING);
            // The refusal precedes planning and issuance, so the original run stays recoverable
            // by a format that can settle its own terminal instead of straining the table lease.
            var recovered = fixture.host.execute(qualified).orElseThrow();
            assertThat(recovered.run().runId()).isEqualTo(pending.runId());
            assertThat(recovered.run().state()).isEqualTo(MaintenanceRunState.SKIPPED);
            assertThat(recovered.publication()).hasValueSatisfying(publication -> {
                assertThat(publication.inputFilesReplaced()).isZero();
                assertThat(publication.outputFilesPublished()).isZero();
            });
            assertThat(fixture.history.findPendingWorkerCompaction(qualified.table().tableId())).isEmpty();
            assertThat(fixture.leases.currentHolder("table-maintenance:" + qualified.table().tableId())).isEmpty();
        }
    }

    @Test
    void shutdownDuringAnActiveRetryHandsOriginalAdmissionToRecovery() throws Exception {
        try (var fixture = new HostFixture()) {
            var target = target(fixture.history, new AtomicInteger());
            assertThatThrownBy(() -> fixture.host.execute(target))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("metadata unavailable");
            var original = fixture.history.findPendingWorkerCompaction(target.table().tableId()).orElseThrow();
            String executionId = original.runId().toString();
            String leaseKey = "table-maintenance:" + target.table().tableId();
            var anchor = fixture.anchors.current(executionId).orElseThrow();
            var lease = fixture.leases.currentHolder(leaseKey).orElseThrow();

            var entered = new java.util.concurrent.CountDownLatch(1);
            var proceed = new java.util.concurrent.CountDownLatch(1);
            var checks = new AtomicInteger();
            var retry = new WorkerCompactionRunHost.Target(target.table(), target.operation(), target.mode(),
                    target.version(), target.physical(), target.catalog(), target.security(), target.connector(),
                    () -> {
                        if (checks.incrementAndGet() != 2) return;
                        entered.countDown();
                        try {
                            if (!proceed.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
                                throw new AssertionError("Host close did not finish independently");
                            }
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException("retry interrupted", interrupted);
                        }
                        throw new IllegalStateException("metadata closed during retry");
                    });
            var visitor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var pending = visitor.submit(() -> fixture.host.execute(retry));
                assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> fixture.host.closeAndDrain(10))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("still own deployment");
                proceed.countDown();
                assertThatThrownBy(() -> pending.get(5, java.util.concurrent.TimeUnit.SECONDS))
                        .hasRootCauseMessage("metadata closed during retry");
                fixture.host.closeAndDrain(5000);
                assertThat(fixture.history.findPendingWorkerCompaction(target.table().tableId()))
                        .contains(original);
                assertThat(fixture.anchors.current(executionId)).isEmpty();
                assertThat(fixture.anchors.isQueryRetired(executionId)).isFalse();
                assertThat(fixture.leases.currentHolder(leaseKey))
                        .hasValueSatisfying(current -> {
                            assertThat(current.holderId()).isEqualTo(lease.holderId());
                            assertThat(current.epoch()).isEqualTo(lease.epoch());
                        });
                assertThat(anchor.executionId()).isEqualTo(executionId);
            } finally {
                proceed.countDown();
                visitor.shutdownNow();
            }
        }
    }

    @Test
    void deploymentCannotRetireWhileAdmissionIsReadingMetadataBeforeSessionReservation() throws Exception {
        try (var fixture = new HostFixture()) {
            var target = target(fixture.history, new AtomicInteger());
            var entered = new java.util.concurrent.CountDownLatch(1);
            var leave = new java.util.concurrent.CountDownLatch(1);
            var blocking = new WorkerCompactionRunHost.Target(target.table(), target.operation(), target.mode(),
                    target.version(), target.physical(), target.catalog(), target.security(), target.connector(),
                    () -> {
                        entered.countDown();
                        try {
                            if (!leave.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
                                throw new AssertionError("Admission did not leave before timeout");
                            }
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                    });
            var visitor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var pending = visitor.submit(() -> fixture.host.execute(blocking));
                assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> fixture.host.closeAndDrain(10))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("still own deployment");
                assertThatThrownBy(() -> fixture.host.execute(target))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("host is closed");
                leave.countDown();
                assertThatThrownBy(() -> pending.get(5, java.util.concurrent.TimeUnit.SECONDS))
                        .hasRootCauseMessage("Distributed compaction host is closed");
                fixture.host.closeAndDrain(5000);
                assertThat(fixture.leases.currentHolder("table-maintenance:" + target.table().tableId())).isEmpty();
                assertThat(fixture.history.findPendingWorkerCompaction(target.table().tableId())).isEmpty();
            } finally {
                leave.countDown();
                visitor.shutdownNow();
            }
        }
    }

    @Test
    void closeDuringPreAdmissionLeavesNoUnadmittedResources() {
        try (var fixture = new HostFixture()) {
            var target = target(fixture.history, new AtomicInteger());
            var checks = new AtomicInteger();
            var closing = new WorkerCompactionRunHost.Target(target.table(), target.operation(), target.mode(),
                    target.version(), target.physical(), target.catalog(), target.security(), target.connector(),
                    () -> {
                        if (checks.incrementAndGet() == 2) fixture.host.close();
                    });
            assertThatThrownBy(() -> fixture.host.execute(closing))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("host is closed");
            assertThat(fixture.history.findPendingWorkerCompaction(target.table().tableId())).isEmpty();
            assertThat(fixture.leases.currentHolder("table-maintenance:" + target.table().tableId())).isEmpty();
        }
    }

    @Test
    void idleExpiredRunIsReturnedToRecoveryAndFreesOnlyItsLocalCapacity() {
        var clock = new ManualClock();
        try (var fixture = new HostFixture(clock)) {
            var original = target(fixture.history, new AtomicInteger());
            assertThatThrownBy(() -> fixture.host.execute(original))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("metadata unavailable");
            var run = fixture.history.findPendingWorkerCompaction(original.table().tableId()).orElseThrow();
            String executionId = run.runId().toString();
            String leaseKey = "table-maintenance:" + original.table().tableId();
            var lease = fixture.leases.currentHolder(leaseKey).orElseThrow();

            fixture.host.expireIdleRuns();
            assertThat(fixture.anchors.current(executionId)).isPresent();

            // No further query visits are required. The deployment's periodic sweep owns this lifecycle.
            clock.advance(Duration.ofSeconds(31));
            fixture.host.expireIdleRuns();
            fixture.host.expireIdleRuns();
            assertThat(fixture.history.findPendingWorkerCompaction(original.table().tableId())).contains(run);
            assertThat(fixture.anchors.current(executionId)).isEmpty();
            assertThat(fixture.anchors.isQueryRetired(executionId)).isFalse();
            assertThat(fixture.leases.currentHolder(leaseKey))
                    .hasValueSatisfying(current -> {
                        assertThat(current.holderId()).isEqualTo(lease.holderId());
                        assertThat(current.epoch()).isEqualTo(lease.epoch());
                    });

            // The bounded local host has capacity for another table, not a replacement original run.
            var other = target(fixture.history, new AtomicInteger(1));
            assertThat(fixture.host.execute(other)).hasValueSatisfying(outcome ->
                    assertThat(outcome.run().state()).isEqualTo(MaintenanceRunState.SKIPPED));
            assertThat(fixture.history.findPendingWorkerCompaction(original.table().tableId())).contains(run);
        }
    }

    @Test
    void activeExpiredVisitorRetainsItsOwnerUntilItActuallyLeaves() throws Exception {
        var clock = new ManualClock();
        try (var fixture = new HostFixture(clock)) {
            var target = target(fixture.history, new AtomicInteger());
            assertThatThrownBy(() -> fixture.host.execute(target))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("metadata unavailable");
            var original = fixture.history.findPendingWorkerCompaction(target.table().tableId()).orElseThrow();
            String executionId = original.runId().toString();
            var entered = new java.util.concurrent.CountDownLatch(1);
            var proceed = new java.util.concurrent.CountDownLatch(1);
            var checks = new AtomicInteger();
            var retry = new WorkerCompactionRunHost.Target(target.table(), target.operation(), target.mode(),
                    target.version(), target.physical(), target.catalog(), target.security(), target.connector(),
                    () -> {
                        if (checks.incrementAndGet() != 2) return;
                        entered.countDown();
                        try {
                            if (!proceed.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
                                throw new AssertionError("Expiry sweep did not finish independently");
                            }
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException("retry interrupted", interrupted);
                        }
                        throw new IllegalStateException("metadata unavailable after deadline");
                    });
            var visitor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var pending = visitor.submit(() -> fixture.host.execute(retry));
                assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                clock.advance(Duration.ofSeconds(31));
                fixture.host.expireIdleRuns();
                assertThat(fixture.anchors.current(executionId)).isPresent();
                proceed.countDown();
                assertThatThrownBy(() -> pending.get(5, java.util.concurrent.TimeUnit.SECONDS))
                        .hasRootCauseMessage("metadata unavailable after deadline");
                assertThat(fixture.anchors.current(executionId)).isEmpty();
                assertThat(fixture.anchors.isQueryRetired(executionId)).isFalse();
                assertThat(fixture.history.findPendingWorkerCompaction(target.table().tableId()))
                        .contains(original);
            } finally {
                proceed.countDown();
                visitor.shutdownNow();
            }
        }
    }

    private static final class ManualClock extends Clock {
        private final AtomicReference<Instant> current = new AtomicReference<>(Instant.now());

        void advance(Duration elapsed) {
            current.updateAndGet(now -> now.plus(elapsed));
        }

        @Override
        public ZoneId getZone() { return ZoneOffset.UTC; }

        @Override
        public Clock withZone(ZoneId zone) {
            if (!ZoneOffset.UTC.equals(zone)) throw new UnsupportedOperationException("UTC test clock");
            return this;
        }

        @Override
        public Instant instant() { return current.get(); }
    }

    /** Actual in-memory lifecycle authorities; the connector can fail metadata publication deterministically. */
    private static final class HostFixture implements AutoCloseable {
        final InMemoryDistributedLease leases = new InMemoryDistributedLease();
        final InMemoryExecutionAnchorStore anchors = new InMemoryExecutionAnchorStore();
        final TableControlMaintenanceService history =
                new TableControlMaintenanceService(new InMemoryTableControlMaintenanceStore());
        final QueryControlPlaneFixture control = new QueryControlPlaneFixture();
        final HighAvailabilityCoordinationService coordination = new HighAvailabilityCoordinationService(leases,
                new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000), anchors);
        final InMemoryQueryStateJournal journal = new InMemoryQueryStateJournal();
        final WorkerCompactionRunHost host;

        HostFixture() {
            this(Clock.systemUTC());
        }

        HostFixture(Clock clock) {
            this(clock, Optional.empty());
        }

        HostFixture(Clock clock, Optional<WorkerCompactionRunHost.RecordedPlanner> planner) {
            coordination.start("coordinator");
            var receiver = new TaskStatusReceiver(TaskStatusReceiverContext.withoutSpeculation(
                    control.queries(), control.tracker(), control.workers(), new InMemoryWriteCommitJournal()));
            var coordinator = new WorkerCompactionCoordinator(unused(TaskDispatcher.class), journal,
                    unused(RecoveredTaskDrainJournal.class), unused(CompactionWorkerTaskAuthority.class),
                    new EmptyPageAuthority(), control.tracker(), receiver, unused(WorkerSelector.class),
                    (worker, security, work) -> { throw new AssertionError("No group needs a Worker"); },
                    coordination::getCurrentEpoch, Clock.systemUTC());
            var limits = new WorkerCompactionRunHost.Limits(new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096),
                    Duration.ofSeconds(30), 2, 2, Duration.ofMillis(100), Duration.ofMillis(1));
            var authorities = new WorkerCompactionRunHost.Authorities(coordination, leases, history, "coordinator");
            var policy = new WorkerCompactionRunHost.Policy() {
                @Override
                public Optional<WorkerCompactionRunHost.Limits> qualify(WorkerCompactionRunHost.Target target) {
                    return Optional.of(limits);
                }

                @Override
                public Optional<WorkerCompactionRunHost.RecordedPlanner> recordedPlanner(
                        WorkerCompactionRunHost.Target target) {
                    return planner;
                }
            };
            host = new WorkerCompactionRunHost(coordinator, authorities, policy, clock, Duration.ofSeconds(30), 1);
            var owner = new ControlledTableMaintenance(new CatalogRegistry(memoryTableStores(), null),
                    history, leases, "coordinator", new OtelExecutionTraceContextFactory());
            owner.installWorkerCompaction(host);
        }

        @Override
        public void close() {
            try (control; coordination; journal; host) {
                // Release in reverse ownership order.
            }
        }
    }

    private static WorkerCompactionRunHost.Target target(TableControlMaintenanceService history,
            AtomicInteger calls) {
        return target(history, calls, true, true);
    }

    private static WorkerCompactionRunHost.Target target(TableControlMaintenanceService history,
            AtomicInteger calls, boolean settlesTerminal, boolean failFirstPublication) {
        var now = Instant.now();
        var table = TableControlRecord.builder().tableId(UUID.randomUUID()).name("cat", "db", "table")
                .format("fixture").ownershipMode(OwnershipMode.MANAGED).state(TableControlState.ACTIVE)
                .provenance(TableControlProvenance.CREATED).metadataRevision(1).createdAt(now).updatedAt(now).build();
        var physical = new TableIdentity("fixture", "physical-table", "location", "schema");
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("cat").setConnectorProvider("fixture")
                .setCatalogIncarnationId("deployment").setCatalogRevision(1).build();
        var security = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor").build();
        return new WorkerCompactionRunHost.Target(table, MaintenanceOperation.COMPACT, "MANUAL", "source-1",
                physical, catalog, security, run -> Optional.of(new CompactionMaintenance() {
                    @Override
                    public CompactionPlan plan(ConnectorMaintenanceRun original, TableIdentity identity,
                            CompactionPlan.Budget budget, Runnable requireAuthority) {
                        requireAuthority.run();
                        return new CompactionPlan(original, identity, new TableVersionToken("fixture", "source-1"),
                                "a".repeat(64), budget);
                    }

                    @Override
                    public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
                        requireAuthority.run();
                        return new CompactionPlanPage(cursor, List.of(), Optional.empty());
                    }

                    @Override
                    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
                        throw new AssertionError("No local stage is permitted");
                    }

                    @Override
                    public boolean settlesDurableNoRewrite() {
                        return settlesTerminal;
                    }

                    @Override
                    public void completeNoRewrite(CompactionPlan plan, CompactionPlanPage emptyPage,
                            Runnable requireAuthority) {
                        if (!settlesTerminal) {
                            throw new UnsupportedOperationException(
                                    "Durable no-rewrite completion is unavailable for this connector");
                        }
                        requireAuthority.run();
                        assertThat(emptyPage.groups()).isEmpty();
                        if (failFirstPublication && calls.incrementAndGet() == 1) {
                            throw new IllegalStateException("metadata unavailable");
                        }
                        var admission = history.requireRun(run.runId());
                        history.finishRun(admission, MaintenanceRunState.SKIPPED, admission.versionBefore(),
                                Map.of("no_rewrite", "true"));
                    }
                }), () -> {});
    }

    private static <T> T unused(Class<T> type) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, args) -> { throw new AssertionError("No rewrite called " + method); }));
    }

    private static final class EmptyPageAuthority implements CompactionPageAuthority {
        private State state;
        private int issues;

        @Override
        public Optional<State> load(CompactionPlanPage.Cursor cursor) {
            return Optional.ofNullable(state).filter(value -> value.issued().page().cursor().equals(cursor));
        }

        @Override
        public State issue(CompactionPlanPage page) {
            issues++;
            state = new State(new Issued(page, List.of()), Optional.empty());
            return state;
        }

        @Override
        public State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> receipts) {
            assertThat(issued).isEqualTo(state.issued());
            assertThat(receipts).isEmpty();
            state = new State(issued, Optional.of(receipts));
            return state;
        }
    }
}
