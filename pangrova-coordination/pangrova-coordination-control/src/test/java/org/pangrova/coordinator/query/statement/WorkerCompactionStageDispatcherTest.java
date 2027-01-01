package org.pangrova.coordinator.query.statement;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.CanonicalRequest;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.StageEvidence;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.Original;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.pangrova.coordinator.query.statement.enums.Result;
import org.pangrova.coordinator.query.statement.enums.Status;

class WorkerCompactionStageDispatcherTest {
    @Test
    void sharedAdmissionBuildsExactOriginalRequestAndBoundedGrant() {
        var f = new Fixture();
        var original = f.request.taskRequest();
        var grant = original.getResourceGrant().toBuilder().setSpillBytes(8192).build();
        var submitted = WorkerCompactionAdmissionSelector.request(f.work, f.anchor, original.getSecurity(),
                original.getDeadlineEpochMs(), original.getAttempt().getControlEpoch(), f.workerIdentity, grant);
        var request = submitted.taskRequest();
        assertEquals(f.work, CompactionStageCodec.decodeTask(request));
        assertEquals(f.workerIdentity.toProto(), request.getAttempt().getWorkerExecutionIdentity());
        assertEquals(CompactionWorkerTaskAuthority.taskId(f.work.attempt().attemptId()),
                request.getAttempt().getTaskId());
        assertEquals(request.getAttempt().getTaskId() + ":stage", request.getResourceGrant().getGrantId());
        assertEquals(8192, request.getResourceGrant().getSpillBytes());
        assertEquals(f.work.attempt().attemptId(),
                org.pangrova.coordinator.task.TaskJournalEventContext.scheduled(request, f.now.toEpochMilli())
                        .eventId());
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> WorkerCompactionAdmissionSelector.request(f.work, f.anchor, original.getSecurity(),
                        original.getDeadlineEpochMs(), 1, f.workerIdentity,
                        grant.toBuilder().setJvmHeapBytes(1).build()));
    }

    @Test
    void exactOriginalIssuancePrecedesDispatchAndRecoveryRetainsOnlyDrain() throws Exception {
        var f = new Fixture();
        assertEquals(Status.DISPATCH_ACKNOWLEDGED,
                f.adapter.issue(f.request, f.worker(), f.anchor));
        assertEquals(List.of("atomic-enrollment", "dispatch"), f.calls);
        assertEquals(Status.ORIGINAL_REMAINS_OWNED,
                f.adapter.issue(f.request, f.worker(), f.anchor));
        assertEquals(2, f.calls.size());
        assertEquals(Status.ORIGINAL_DRAIN_RETAINED,
                f.adapter.recover(f.work, f.successor()));
        assertEquals(List.of("atomic-enrollment", "dispatch", "recover", "retain"), f.calls);
        assertEquals(Status.ORIGINAL_DRAIN_RETAINED,
                f.adapter.recover(f.work, f.successor()));
        assertEquals(4, f.calls.size());
    }

    @Test
    void rosterRestoresTheScheduledFactAndRejectsAnotherOrNoncanonicalCommand() {
        var f = new Fixture();
        assertEquals(Status.DISPATCH_ACKNOWLEDGED, f.adapter.issue(f.request, f.worker(), f.anchor));
        var original = CompactionIssuance.prepare(f.original, f.request.canonicalBytes());
        var bytes = original.roster();
        var worker = f.worker();
        var restored = CompactionIssuance.read(bytes, worker.workerId(), worker.host(), worker.httpPort());
        assertEquals(f.original, restored.event());
        assertEquals(f.request.taskRequest(), restored.request());
        var invalid = new Fixture();
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> CompactionIssuance.prepare(f.original, invalid.request.canonicalBytes()));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () ->
                CompactionIssuance.read(java.util.Arrays.copyOf(bytes, bytes.length + 1),
                        worker.workerId(), worker.host(), worker.httpPort()));
        java.util.Arrays.fill(bytes, 0, Long.BYTES, (byte) 0);
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () ->
                CompactionIssuance.read(bytes, worker.workerId(), worker.host(), worker.httpPort()));
    }

    @Test
    void interruptedAtomicEnrollmentLeavesNoOwnedTaskAndCanRetry() {
        var f = new Fixture();
        f.holdAssociation = true;
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> f.adapter.issue(f.request, f.worker(), f.anchor));
        assertTrue(f.original == null);
        assertTrue(!f.bound);
        assertEquals(List.of("atomic-enrollment"), f.calls);
        f.holdAssociation = false;
        assertEquals(Status.DISPATCH_ACKNOWLEDGED,
                f.adapter.issue(f.request, f.worker(), f.anchor));
        assertEquals(List.of("atomic-enrollment", "atomic-enrollment", "dispatch"), f.calls);
    }

    @Test
    void dispatchAlreadyClaimedBeforeTransportCannotSendOrReleaseAgain() {
        var f = new Fixture();
        f.claimedElsewhere = true;
        assertEquals(Status.ORIGINAL_REMAINS_OWNED, f.adapter.issue(f.request, f.worker(), f.anchor));
        assertEquals(List.of("atomic-enrollment"), f.calls);
        assertTrue(!f.tracker.originalDispatchAcknowledged(f.request.taskRequest().getAttempt().getTaskId()));
        assertEquals(1, f.tracker.placementLoad(f.worker()));
        assertTrue(!f.drained);
    }

    @Test
    void originalStatusReceiptCannotAuthorizeAWorkerSend() {
        var f = new Fixture();
        f.statusOnly = true;
        assertEquals(Status.ORIGINAL_REMAINS_OWNED, f.adapter.issue(f.request, f.worker(), f.anchor));
        assertEquals(List.of("atomic-enrollment"), f.calls);
        assertTrue(!f.tracker.originalDispatchAcknowledged(f.request.taskRequest().getAttempt().getTaskId()));
        assertEquals(1, f.tracker.placementLoad(f.worker()));
    }

    @Test
    void mismatchedOriginalDispatchCannotEnterWorkerTransport() {
        var f = new Fixture();
        f.foreignClaim = true;
        assertThrows(IllegalStateException.class, () -> f.adapter.issue(f.request, f.worker(), f.anchor));
        assertEquals(List.of("atomic-enrollment"), f.calls);
        assertTrue(!f.tracker.originalDispatchAcknowledged(f.request.taskRequest().getAttempt().getTaskId()));
        assertEquals(1, f.tracker.placementLoad(f.worker()));
        assertTrue(!f.drained);
    }

    @Test
    void sameOwnerResolvesUnacknowledgedDispatchFromDurableOwnerWithoutResending() {
        var f = new Fixture();
        f.originalWorkerAvailable = true;
        f.loseAcknowledgement = true;
        assertEquals(Status.ORIGINAL_REMAINS_OWNED,
                f.adapter.issue(f.request, f.worker(), f.anchor));
        assertEquals(List.of("atomic-enrollment", "dispatch"), f.calls);
        var reopened = new WorkerCompactionStageDispatcher(f, f, f.tracker);
        for (int i = 0; i < 2; i++) {
            assertEquals(Optional.empty(), reopened.advanceOwned(f.work, f.anchor, () -> {
                throw new AssertionError("Original cannot select another Worker");
            }, () -> true, () -> {}));
        }
        assertEquals(List.of("atomic-enrollment", "dispatch"), f.calls);
        assertTrue(!f.tracker.originalDispatchAcknowledged(f.request.taskRequest().getAttempt().getTaskId()));
        assertEquals(1, f.tracker.placementLoad(f.worker()));
    }

    @Test
    void restartedProcessResolvesExactOriginalDispatchWithoutAnotherSendOrRelease() {
        var f = new Fixture();
        f.originalWorkerAvailable = true;
        f.loseAcknowledgement = true;
        assertEquals(Status.ORIGINAL_REMAINS_OWNED,
                f.adapter.issue(f.request, f.worker(), f.anchor));
        assertEquals(List.of("atomic-enrollment", "dispatch"), f.calls);
        var restartedTracker = new org.pangrova.coordinator.task.CoordinatorTaskTracker();
        restartedTracker.installOriginalDispatchResolver(request -> {
            var resolved = f.resolveOriginalDispatch(f.work);
            return resolved.map(org.pangrova.persistence.workflow.api.maintenance
                    .CompactionWorkerTaskAuthority.OriginalDispatch::resolved);
        });
        var restarted = new WorkerCompactionStageDispatcher(f, f, restartedTracker);
        for (int i = 0; i < 2; i++) {
            assertEquals(Optional.empty(), restarted.advanceOwned(f.work, f.anchor, () -> {
                throw new AssertionError("Restart cannot select another Worker");
            }, () -> true, () -> {}));
        }
        assertEquals(List.of("atomic-enrollment", "dispatch"), f.calls);
        assertTrue(f.resolveCalls >= 1);
        assertTrue(!f.drained);
        assertEquals(0, restartedTracker.placementLoad(f.worker()));
    }

    @Test
    void firstTransportReopensFromDurableRequestAfterInterruptedEnrollmentHandoff() {
        var f = new Fixture();
        var seal = CanonicalTaskAdmissionSeals.create(f.request.taskRequest());
        f.original = new TaskStateEvent(new org.pangrova.query.api.journal.JournalEventContext(
                f.work.attempt().attemptId(), f.now.toEpochMilli(), f.anchor.ownerId()),
                f.anchor.executionId(), seal.getAttempt().getTaskId(), "w-1", "SCHEDULED", 0, 0,
                new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        f.originalWorkerAvailable = true;
        assertEquals(Optional.empty(), f.adapter.advanceOwned(f.work, f.anchor, () -> {
            throw new AssertionError("Persisted original must not create another admission");
        }, () -> true, () -> {}));
        assertEquals(List.of("dispatch"), f.calls);
        assertEquals(f.request, f.tracker.getTaskRequest(seal.getAttempt().getTaskId()));
        assertTrue(f.tracker.originalDispatchAcknowledged(seal.getAttempt().getTaskId()));
    }

    @Test
    void recoversThePersistedOriginalWithoutSelectingAnotherWorker() {
        var f = new Fixture();
        var seal = CanonicalTaskAdmissionSeals.create(f.request.taskRequest());
        f.original = new TaskStateEvent(new org.pangrova.query.api.journal.JournalEventContext(
                f.work.attempt().attemptId(), f.now.toEpochMilli(), f.anchor.ownerId()),
                f.anchor.executionId(), seal.getAttempt().getTaskId(), "w-1", "SCHEDULED", 0, 0,
                new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        assertEquals(Status.ORIGINAL_DRAIN_RETAINED,
                f.adapter.recover(f.work, f.successor()));
        assertEquals(List.of("recover", "retain"), f.calls);
        // An exit-only recovery is not proof of a staged output inventory.
        assertEquals(Optional.empty(), f.adapter.advanceOwned(f.work, f.successor(), () -> {
            throw new AssertionError("A drained attempt must not select another Worker");
        }, () -> {
            throw new AssertionError("A retained drain must not be requested again");
        }, () -> {}));
        assertEquals(List.of("recover", "retain"), f.calls);
    }

    @Test
    void originalStageReportReplaysWithoutReassigningWorkerOrImplyingDrain() {
        var f = new Fixture();
        var request = f.request.taskRequest();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        f.original = new TaskStateEvent(new org.pangrova.query.api.journal.JournalEventContext(
                f.work.attempt().attemptId(), f.now.toEpochMilli(), f.anchor.ownerId()),
                f.anchor.executionId(), seal.getAttempt().getTaskId(), "w-1", "SCHEDULED", 0, 0,
                new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        var receipt = new CompactionStage.Receipt(f.work.attempt().identity(), "e".repeat(64), "output", 1, 10);
        var report = CompactionStageCodec.stageReport(request, receipt);
        assertEquals(Optional.empty(), f.adapter.recoverStageReceipt(f.work));
        f.adapter.retainStageReport(request, f.original.workerId(), 1, f.now.toEpochMilli(), report.toByteArray());
        var reopened = new WorkerCompactionStageDispatcher(f, f, f.tracker);
        assertEquals(Optional.of(receipt), reopened.recoverStageReceipt(f.work));
        assertEquals(List.of("stage-output"), f.calls);
        assertTrue(!f.drained);
    }

    @Test
    void deferredPageWaitsForOriginalReportAndSeparatePhysicalDrainThenReopensWithoutPlacement() {
        var f = new Fixture();
        var request = f.request.taskRequest();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        f.original = new TaskStateEvent(new org.pangrova.query.api.journal.JournalEventContext(
                f.work.attempt().attemptId(), f.now.toEpochMilli(), f.anchor.ownerId()),
                f.anchor.executionId(), seal.getAttempt().getTaskId(), "w-1", "SCHEDULED", 0, 0,
                new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(f.work.attempt().plan()),
                List.of(f.work.attempt().group()), Optional.empty());
        var issued = new CompactionPageAuthority.Issued(page, List.of(f.work.attempt()));
        var original = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.anchor, work -> {
                    throw new AssertionError("Owned attempt must not select another Worker");
                }, 1);
        assertEquals(Optional.empty(), original.stageOrReplayAvailable(issued, () -> {}));
        var receipt = new CompactionStage.Receipt(f.work.attempt().identity(), "e".repeat(64), "output", 1, 10);
        var report = CompactionStageCodec.stageReport(request, receipt);
        f.adapter.retainStageReport(request, f.original.workerId(), 1, f.now.toEpochMilli(), report.toByteArray());
        assertEquals(Optional.empty(), original.stageOrReplayAvailable(issued, () -> {}));

        var resumed = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.successor(), work -> {
                    throw new AssertionError("Recovery must use the original Worker");
                }, 1);
        assertEquals(Optional.of(List.of(receipt)), resumed.stageOrReplayAvailable(issued, () -> {}));
        assertEquals(Optional.of(List.of(receipt)), resumed.stageOrReplayAvailable(issued, () -> {}));
        assertEquals(List.of("stage-output", "recover", "retain"), f.calls);
    }

    @Test
    void workerRunSchedulerVisitsOriginalAuthorityUntilStageAndDrainAreSettled() {
        var f = new Fixture();
        var request = f.request.taskRequest();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        f.original = new TaskStateEvent(new org.pangrova.query.api.journal.JournalEventContext(
                f.work.attempt().attemptId(), f.now.toEpochMilli(), f.anchor.ownerId()),
                f.anchor.executionId(), seal.getAttempt().getTaskId(), "w-1", "SCHEDULED", 0, 0,
                new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        var plan = f.work.attempt().plan();
        var cursor = CompactionPlanPage.Cursor.start(plan);
        var page = new CompactionPlanPage(cursor, List.of(f.work.attempt().group()), Optional.empty());
        var fixture = new SchedulerPage(new CompactionPageAuthority.Issued(page, List.of(f.work.attempt())));
        var originalStage = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.anchor, work -> {
                    throw new AssertionError("Original attempt does not select a replacement Worker");
                }, 1);
        var scheduler = new WorkerCompactionRunScheduler(plan, fixture, fixture, originalStage);
        var first = scheduler.visit(cursor, 4, java.time.Duration.ofSeconds(30), () -> {});
        assertTrue(first.pending());
        assertEquals(Optional.of(cursor), first.next());
        assertEquals(0, first.completedPages());

        var receipt = new CompactionStage.Receipt(f.work.attempt().identity(), "e".repeat(64), "output", 1, 10);
        f.adapter.retainStageReport(request, f.original.workerId(), 1, f.now.toEpochMilli(),
                CompactionStageCodec.stageReport(request, receipt).toByteArray());
        assertTrue(scheduler.visit(cursor, 4, java.time.Duration.ofSeconds(30), () -> {}).pending());
        var successorStage = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.successor(), work -> {
                    throw new AssertionError("Recovery does not select a replacement Worker");
                }, 1);
        var recovered = new WorkerCompactionRunScheduler(plan, fixture, fixture, successorStage);
        var completed = recovered.visit(cursor, 4, java.time.Duration.ofSeconds(30), () -> {});
        assertTrue(!completed.pending());
        assertEquals(Optional.empty(), completed.next());
        assertEquals(1, completed.completedPages());
        assertEquals(Optional.of(List.of(receipt)), fixture.state.settled());
        assertEquals(1, fixture.settlements);
        assertEquals(completed, recovered.visit(cursor, 4, java.time.Duration.ofSeconds(30), () -> {}));
        assertEquals(1, fixture.settlements);
        assertEquals(List.of("stage-output", "recover", "retain"), f.calls);
    }

    @Test
    void workerActionBudgetIsSharedAcrossPagesOfOneSchedulerVisit() {
        var f = new Fixture();
        var request = f.request.taskRequest();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        f.original = new TaskStateEvent(new org.pangrova.query.api.journal.JournalEventContext(
                f.work.attempt().attemptId(), f.now.toEpochMilli(), f.anchor.ownerId()),
                f.anchor.executionId(), seal.getAttempt().getTaskId(), "w-1", "SCHEDULED", 0, 0,
                new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        var plan = f.work.attempt().plan();
        var first = CompactionPlanPage.Cursor.start(plan);
        var second = new CompactionPlanPage.Cursor(plan, 1, Optional.of("second"));
        var firstPage = new CompactionPlanPage(first, List.of(f.work.attempt().group()), Optional.of(second));
        var group = new CompactionPlan.Group(1, f.work.attempt().group().scope(), "e".repeat(64),
                "second-inventory", 1, 10, 4096);
        var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
        f.unissuedAttempts.add(attempt.attemptId());
        var secondPage = new CompactionPlanPage(second, List.of(group), Optional.empty());
        var firstStore = new SchedulerPage(new CompactionPageAuthority.Issued(firstPage, List.of(f.work.attempt())));
        var secondStore = new SchedulerPage(new CompactionPageAuthority.Issued(secondPage, List.of(attempt)));
        CompactionPageAuthority authority = new CompactionPageAuthority() {
            @Override
            public Optional<State> load(CompactionPlanPage.Cursor cursor) {
                return (cursor.equals(first) ? firstStore : secondStore).load(cursor);
            }

            @Override
            public State issue(CompactionPlanPage page) {
                throw new AssertionError("Each page is already durably issued");
            }

            @Override
            public State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> receipts) {
                var store = issued.page().cursor().equals(first) ? firstStore : secondStore;
                return store.settleAfterDrains(issued, receipts);
            }
        };
        var receipt = new CompactionStage.Receipt(f.work.attempt().identity(), "f".repeat(64), "output", 1, 10);
        f.adapter.retainStageReport(request, f.original.workerId(), 1, f.now.toEpochMilli(),
                CompactionStageCodec.stageReport(request, receipt).toByteArray());
        var selections = new java.util.concurrent.atomic.AtomicInteger();
        var stages = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.successor(), work -> {
                    assertEquals(attempt, work.attempt());
                    selections.incrementAndGet();
                    return Optional.empty();
                }, 1);
        var scheduler = new WorkerCompactionRunScheduler(plan, firstStore, authority, stages);
        var progress = scheduler.visit(first, 4, java.time.Duration.ofSeconds(30), () -> {});
        assertEquals(List.of("stage-output", "recover", "retain"), f.calls);
        assertEquals(Optional.of(second), progress.next());
        assertEquals(1, progress.completedPages());
        assertTrue(progress.pending());
        assertEquals(0, selections.get());
        assertTrue(scheduler.hasUnvisitedPendingGroups(progress));
        assertEquals(1, firstStore.settlements);
        assertEquals(0, secondStore.settlements);

        // A new scheduler visit replenishes exactly one unit, leaving the same pending page.
        var resumed = scheduler.visit(second, 4, java.time.Duration.ofSeconds(30), () -> {});
        assertEquals(Optional.of(second), resumed.next());
        assertEquals(0, resumed.completedPages());
        assertTrue(resumed.pending());
        assertTrue(!scheduler.hasUnvisitedPendingGroups(resumed));
        assertEquals(1, selections.get());
    }

    @Test
    void elapsedVisitBudgetYieldsInsideTheOriginalPendingPageAndReplaysAfterRestart() {
        var f = new Fixture();
        var plan = f.work.attempt().plan();
        var attempts = new ArrayList<CompactionStage.Attempt>();
        attempts.add(f.work.attempt());
        for (int i = 1; i <= 2; i++) {
            var group = new CompactionPlan.Group(i, f.work.attempt().group().scope(),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex("input-" + i), "inventory-" + i,
                    1, 10, 4096);
            attempts.add(new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
        }
        var cursor = CompactionPlanPage.Cursor.start(plan);
        var page = new CompactionPlanPage(cursor,
                attempts.stream().map(CompactionStage.Attempt::group).toList(), Optional.empty());
        var authority = new SchedulerPage(new CompactionPageAuthority.Issued(page, attempts));
        // All original Worker receipts and joined drains have become available during the outage.
        var retained = attempts.stream().map(f::retainFinishedGroup).toList();
        var nanos = new java.util.concurrent.atomic.AtomicLong();
        f.onOriginalRead = () -> nanos.addAndGet(11);
        var originalStage = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.successor(), work -> {
                    throw new AssertionError("Original completed work never selects a replacement Worker");
                }, 8, nanos::get);
        var scheduler = new WorkerCompactionRunScheduler(plan, authority, authority, originalStage);
        var execution = new WorkerCompactionRunExecution(plan, scheduler, authority, authority, () -> {});
        var quantum = java.time.Duration.ofNanos(10);
        for (int i = 0; i < 2; i++) {
            f.originalReads.clear();
            var progress = execution.visit(4, quantum);
            assertTrue(progress.pending());
            assertEquals(Optional.of(cursor), progress.next());
            assertEquals(0, progress.completedPages());
            assertEquals(List.of(attempts.get(i).attemptId()), f.originalReads.stream().distinct().toList());
            assertTrue(!execution.shouldWaitForWorker(progress)); // unvisited groups can progress immediately
            assertEquals(0, authority.settlements);
        }

        // A replacement Coordinator's local continuation is empty; the durable page and exact
        // original receipts remain authoritative. Re-read each group within its own visit.
        var restartedStage = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.successor(), work -> {
                    throw new AssertionError("Recovered work never selects a replacement Worker");
                }, 8, nanos::get);
        var restarted = new WorkerCompactionRunExecution(plan,
                new WorkerCompactionRunScheduler(plan, authority, authority, restartedStage),
                authority, authority, () -> {});
        for (int i = 0; i < attempts.size(); i++) {
            f.originalReads.clear();
            var progress = restarted.visit(4, quantum);
            assertEquals(List.of(attempts.get(i).attemptId()), f.originalReads.stream().distinct().toList());
            if (i + 1 < attempts.size()) {
                assertTrue(progress.pending());
                assertTrue(!restarted.shouldWaitForWorker(progress));
                assertEquals(0, authority.settlements);
            } else {
                assertTrue(!progress.pending());
                assertEquals(1, progress.completedPages());
                assertEquals(Optional.empty(), progress.next());
            }
        }
        assertTrue(restarted.readyToPublish());
        assertEquals(Optional.of(retained), authority.state.settled());
        assertEquals(1, authority.settlements);
        assertEquals(0, authority.publications);
        assertEquals(new CompactionMaintenance.Publication(1, 1, false), restarted.publish());
        assertEquals(1, authority.publications);
        assertTrue(f.calls.isEmpty()); // durable originals required no dispatch, new placement or extra drain
    }

    @Test
    void boundedRunPublishesOnlyAfterDurableStageAndDrainAndReusesExactReceiptOnReplay() {
        var f = new Fixture();
        var request = f.request.taskRequest();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        f.original = new TaskStateEvent(new org.pangrova.query.api.journal.JournalEventContext(
                f.work.attempt().attemptId(), f.now.toEpochMilli(), f.anchor.ownerId()),
                f.anchor.executionId(), seal.getAttempt().getTaskId(), "w-1", "SCHEDULED", 0, 0,
                new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        var plan = f.work.attempt().plan();
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan),
                List.of(f.work.attempt().group()), Optional.empty());
        var fixture = new SchedulerPage(new CompactionPageAuthority.Issued(page, List.of(f.work.attempt())));
        var stage = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.successor(), work -> {
                    throw new AssertionError("Recovery cannot select a replacement Worker");
                }, 1);
        var scheduler = new WorkerCompactionRunScheduler(plan, fixture, fixture, stage);
        var checkpoints = new AtomicInteger();
        var run = new WorkerCompactionRunExecution(plan, scheduler, fixture, fixture, () -> {
            if (checkpoints.get() < 0) throw new IllegalStateException("revoked visitor");
            checkpoints.incrementAndGet();
        });
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () -> run.publish());
        var receipt = new CompactionStage.Receipt(f.work.attempt().identity(), "e".repeat(64), "output", 1, 10);
        f.adapter.retainStageReport(request, f.original.workerId(), 1, f.now.toEpochMilli(),
                CompactionStageCodec.stageReport(request, receipt).toByteArray());
        assertTrue(!run.visit(1, java.time.Duration.ofSeconds(1)).pending());
        assertTrue(run.readyToPublish());
        assertEquals(0, fixture.publications);
        assertEquals(Optional.empty(), run.acknowledgedPublication());
        var actual = run.publish();
        assertEquals(Optional.of(actual), run.acknowledgedPublication());
        assertEquals(1, actual.outputFilesPublished());
        assertEquals(1, fixture.publications);
        int beforeReplay = checkpoints.get();
        assertTrue(beforeReplay > 0);
        assertEquals(actual, run.publish());
        assertEquals(beforeReplay + 1, checkpoints.get());
        checkpoints.set(-1);
        assertEquals("revoked visitor", assertThrows(IllegalStateException.class, run::publish).getMessage());
        assertEquals(1, fixture.publications);

        // A new process reconstructs the original settled chain in bounded visits.
        var reopened = new WorkerCompactionRunExecution(plan, scheduler, fixture, fixture, () -> {});
        assertTrue(!reopened.visit(1, java.time.Duration.ofSeconds(1)).pending());
        assertEquals(1, fixture.settlements);
        assertEquals(Optional.empty(), reopened.acknowledgedPublication());
        assertTrue(reopened.publish().alreadyPublished());
        assertTrue(reopened.acknowledgedPublication().orElseThrow().alreadyPublished());
        assertEquals(2, fixture.publications);
    }

    @Test
    void blockedConnectorDoesNotHoldContinuationMonitorOrPermitTwoPublishers() throws Exception {
        var f = new Fixture();
        var plan = f.work.attempt().plan();
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan),
                List.of(f.work.attempt().group()), Optional.empty());
        var issued = new CompactionPageAuthority.Issued(page, List.of(f.work.attempt()));
        var fixture = new SchedulerPage(issued);
        var receipt = new CompactionStage.Receipt(f.work.attempt().identity(), "f".repeat(64), "output", 1, 16);
        fixture.state = new CompactionPageAuthority.State(issued, Optional.of(List.of(receipt)));
        var stages = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.successor(), work -> { throw new AssertionError("Already settled"); }, 1);
        var scheduler = new WorkerCompactionRunScheduler(plan, fixture, fixture, stages);
        var run = new WorkerCompactionRunExecution(plan, scheduler, fixture, fixture, () -> {});
        run.visit(1, java.time.Duration.ofSeconds(1));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        fixture.onPublish = () -> {
            entered.countDown();
            try {
                assertTrue(release.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        var pool = Executors.newFixedThreadPool(2);
        try {
            var writer = pool.submit(() -> run.publish());
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var observer = pool.submit(() -> {
                assertTrue(run.statistics().isPresent());
                var busy = assertThrows(IllegalStateException.class, () -> run.publish());
                assertTrue(busy.getMessage().contains("active operation"));
            });
            observer.get(5, TimeUnit.SECONDS);
            release.countDown();
            assertEquals(1, writer.get(5, TimeUnit.SECONDS).outputFilesPublished());
            assertEquals(1, fixture.publications);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private static final class SchedulerPage implements CompactionMaintenance, CompactionPageAuthority {
        private State state;
        private int settlements;
        private int publications;
        private Runnable onPublish = () -> {};

        private SchedulerPage(Issued issued) {
            this.state = new State(issued, Optional.empty());
        }

        @Override
        public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity identity,
                CompactionPlan.Budget budget, Runnable fence) {
            throw new AssertionError("Recovery must retain the admitted plan");
        }

        @Override
        public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable fence) {
            throw new AssertionError("Recovery must retain the issued page");
        }

        @Override
        public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable fence) {
            throw new AssertionError("Worker candidate must not execute the coordinator-local stage");
        }

        @Override
        public Publication publish(CompactionPlan plan, SettlementSource source, Runnable fence) {
            onPublish.run();
            var observed = new ArrayList<Settlement>();
            source.visit(observed::add);
            assertEquals(List.of(new Settlement(state.issued().page(), state.settled().orElseThrow())), observed);
            return new Publication(1, 1, publications++ > 0);
        }

        @Override
        public Optional<State> load(CompactionPlanPage.Cursor cursor) {
            assertEquals(state.issued().page().cursor(), cursor);
            return Optional.of(state);
        }

        @Override
        public State issue(CompactionPlanPage page) {
            throw new AssertionError("Recovery must not issue another page");
        }

        @Override
        public State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> receipts) {
            assertEquals(state.issued(), issued);
            settlements++;
            state = new State(issued, Optional.of(receipts));
            return state;
        }
    }

    @Test
    void deferredPageBoundsQualifiedPlacementAttemptsWithoutInventingWork() {
        var f = new Fixture();
        f.anyUnissued = true;
        var plan = f.work.attempt().plan();
        var attempts = new ArrayList<CompactionStage.Attempt>();
        for (int i = 0; i < 3; i++) {
            var group = new CompactionPlan.Group(i, f.work.attempt().group().scope(),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex("input-" + i), "inventory-" + i,
                    1, 10, 4096);
            attempts.add(new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
        }
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan),
                attempts.stream().map(CompactionStage.Attempt::group).toList(), Optional.empty());
        var issued = new CompactionPageAuthority.Issued(page, attempts);
        var selected = new AtomicInteger();
        var visited = new java.util.HashSet<Long>();
        var executor = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.anchor, work -> {
                    selected.incrementAndGet();
                    visited.add(work.attempt().group().ordinal());
                    return Optional.empty();
                }, 2);
        var authority = new SchedulerPage(issued);
        var scheduler = new WorkerCompactionRunScheduler(plan, authority, authority, executor);
        var execution = new WorkerCompactionRunExecution(plan, scheduler, authority, authority, () -> {});
        var first = execution.visit(1, java.time.Duration.ofSeconds(1));
        assertTrue(first.pending());
        assertEquals(2, selected.get());
        assertTrue(!execution.shouldWaitForWorker(first));
        var second = execution.visit(1, java.time.Duration.ofSeconds(1));
        assertTrue(second.pending());
        assertEquals(3, selected.get()); // complete this original sweep, no duplicate placement probe
        assertTrue(execution.shouldWaitForWorker(second));
        assertEquals(java.util.Set.of(0L, 1L, 2L), visited);
        // The next ordinary report/poll visit starts a fresh, again bounded sweep.
        var later = execution.visit(1, java.time.Duration.ofSeconds(1));
        assertTrue(later.pending());
        assertEquals(5, selected.get());
        assertTrue(!execution.shouldWaitForWorker(later));
        assertTrue(f.calls.isEmpty());
    }

    @Test
    void groupObservationBudgetReusesDrainedReceiptsAndReopensFromDurableEvidence() {
        var f = new Fixture();
        var request = f.request.taskRequest();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        f.original = new TaskStateEvent(new org.pangrova.query.api.journal.JournalEventContext(
                f.work.attempt().attemptId(), f.now.toEpochMilli(), f.anchor.ownerId()),
                f.anchor.executionId(), seal.getAttempt().getTaskId(), "w-1", "SCHEDULED", 0, 0,
                new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        f.drained = true;
        var receipt = new CompactionStage.Receipt(f.work.attempt().identity(), "e".repeat(64), "output", 1, 10);
        f.adapter.retainStageReport(request, f.original.workerId(), 1, f.now.toEpochMilli(),
                CompactionStageCodec.stageReport(request, receipt).toByteArray());
        var plan = f.work.attempt().plan();
        var attempts = new ArrayList<CompactionStage.Attempt>();
        attempts.add(f.work.attempt());
        for (int i = 1; i <= 3; i++) {
            var group = new CompactionPlan.Group(i, f.work.attempt().group().scope(),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex("input-" + i), "inventory-" + i,
                    1, 10, 4096);
            var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
            attempts.add(attempt);
            f.unissuedAttempts.add(attempt.attemptId());
        }
        var issued = new CompactionPageAuthority.Issued(
                new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan),
                        attempts.stream().map(CompactionStage.Attempt::group).toList(), Optional.empty()), attempts);
        var selected = new ArrayList<Long>();
        WorkerCompactionStageExecutor.AdmissionSelector selector = work -> {
            selected.add(work.attempt().group().ordinal());
            return Optional.empty();
        };
        var executor = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.anchor, selector, 2);
        f.originalReads.clear();
        assertEquals(Optional.empty(), executor.stageOrReplayAvailable(issued, () -> {}));
        assertEquals(List.of(1L), selected);
        assertTrue(executor.hasUnvisitedPendingGroups(issued.page().cursor()));
        assertEquals(List.of(attempts.get(0).attemptId(), attempts.get(1).attemptId()),
                f.originalReads.stream().distinct().toList());
        int originalEvidenceReads = f.stageEvidenceReads;
        assertTrue(originalEvidenceReads > 0);

        f.originalReads.clear();
        assertEquals(Optional.empty(), executor.stageOrReplayAvailable(issued, () -> {}));
        assertEquals(List.of(1L, 2L, 3L), selected);
        assertTrue(!executor.hasUnvisitedPendingGroups(issued.page().cursor()));
        assertEquals(List.of(attempts.get(2).attemptId(), attempts.get(3).attemptId()),
                f.originalReads.stream().distinct().toList());
        assertEquals(originalEvidenceReads, f.stageEvidenceReads);

        f.originalReads.clear();
        assertEquals(Optional.empty(), executor.stageOrReplayAvailable(issued, () -> {}));
        assertEquals(List.of(1L, 2L, 3L, 1L, 2L), selected);
        assertEquals(List.of(attempts.get(1).attemptId(), attempts.get(2).attemptId()),
                f.originalReads.stream().distinct().toList());
        assertEquals(originalEvidenceReads, f.stageEvidenceReads);

        // Restart reads the exact original again; local cache is not durable authority.
        var reopened = new WorkerCompactionStageExecutor(f.adapter, f.work.catalog(), f.work.schemaName(),
                f.work.tableName(), f.anchor, selector, 2);
        f.originalReads.clear();
        assertEquals(Optional.empty(), reopened.stageOrReplayAvailable(issued, () -> {}));
        assertEquals(List.of(attempts.get(0).attemptId(), attempts.get(1).attemptId()),
                f.originalReads.stream().distinct().toList());
        assertTrue(f.stageEvidenceReads > originalEvidenceReads);

        // Remaining ordinary stage output/drain facts become available out of order.
        // The scheduler's final receipts must retain canonical group order.
        var thirdReceipt = f.retainFinishedGroup(attempts.get(3));
        assertEquals(Optional.empty(), executor.stageOrReplayAvailable(issued, () -> {}));
        var secondReceipt = f.retainFinishedGroup(attempts.get(2));
        var firstReceipt = f.retainFinishedGroup(attempts.get(1));
        var result = executor.stageOrReplayAvailable(issued, () -> {});
        if (result.isEmpty()) result = executor.stageOrReplayAvailable(issued, () -> {});
        assertEquals(Optional.of(List.of(receipt, firstReceipt, secondReceipt, thirdReceipt)), result);
        assertTrue(!executor.hasUnvisitedPendingGroups(issued.page().cursor()));
        assertEquals(result.orElseThrow(), issued.page().verifyStaged(attempts, result.orElseThrow()));
    }

    @Test
    void trackedStageOutputAndPhysicalDrainUseSeparateOrdinaryReportPublication() throws Exception {
        var f = new Fixture();
        var request = f.request.taskRequest();
        var attempt = request.getAttempt();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var scheduled = org.pangrova.coordinator.task.TaskJournalEventContext.scheduled(request, f.now.toEpochMilli());
        assertEquals(f.work.attempt().attemptId(), scheduled.eventId());
        f.original = new TaskStateEvent(scheduled, f.anchor.executionId(), attempt.getTaskId(), "w-1",
                "SCHEDULED", 0, 0, new org.pangrova.query.api.journal.TaskIssuance("localhost", 8080,
                        f.anchor.ownerIncarnation(), f.anchor.fencingToken(), seal.toByteArray()));
        f.bound = true;
        // Local tracker metadata fixture only; no Worker admission or Native capability is advertised.
        f.tracker.registerTask(attempt.getQueryOrJobId(), attempt.getTaskId());
        f.tracker.registerTaskRequest(attempt.getTaskId(), f.request);
        f.tracker.assignWorker(attempt.getTaskId(), f.original.workerId());
        f.tracker.markScheduled(attempt.getQueryOrJobId(), attempt.getTaskId());
        var progress = new ArrayList<String>();
        var wakeup = new CompactionRunWakeup();
        var receiver = new org.pangrova.coordinator.query.statement.CompactionStageReports(f.tracker, f.adapter, id -> {
            progress.add(id);
            wakeup.signal();
        });
        var validator = new org.pangrova.coordinator.query.task.report.CanonicalTaskReportValidator();
        var receipt = new CompactionStage.Receipt(f.work.attempt().identity(), "e".repeat(64), "output", 1, 10);
        var output = CompactionStageCodec.stageReport(request, receipt);
        var stage = org.pangrova.protocol.rest.task.TaskStatusReport.fromAttempt(attempt, "COMPACT_STAGE",
                f.original.workerId(), "FINISHED", null, null, null, 1, f.now.toEpochMilli(), output.toByteArray());
        assertTrue(receiver.accept(f.request, stage, validator.validate(stage, f.request)));
        assertTrue(f.tracker.acknowledgesReportPublication(stage));
        assertEquals(List.of(attempt.getQueryOrJobId()), progress);
        assertEquals(Result.SIGNALLED, wakeup.await(0));
        assertEquals(Optional.of(receipt), f.adapter.recoverStageReceipt(f.work));
        assertTrue(f.tracker.executionDrainReceipt(attempt.getTaskId()).isEmpty());
        assertEquals("SCHEDULED", f.tracker.getTaskState(attempt.getQueryOrJobId(), attempt.getTaskId()).name());

        var physical = TaskReport.newBuilder().setAttempt(attempt).setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
        var drain = org.pangrova.protocol.rest.task.TaskStatusReport.fromAttempt(attempt, "COMPACT_STAGE",
                f.original.workerId(), "FINISHED", null, null, null, 2, f.now.toEpochMilli(), physical.toByteArray());
        var observed = new java.util.ArrayList<TaskReport>();
        f.tracker.addExecutionDrainListener(observed::add);
        // The durable journal cannot acknowledge a physical exit merely because an observer accepted it.
        f.holdDrain = true;
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> receiver.accept(f.request, drain, validator.validate(drain, f.request)));
        assertTrue(!f.tracker.acknowledgesReportPublication(drain));
        assertTrue(!f.tracker.acknowledgesExecutionDrain(drain));
        assertTrue(!f.drained);
        assertTrue(observed.isEmpty());
        assertEquals("SCHEDULED", f.tracker.getTaskState(attempt.getQueryOrJobId(), attempt.getTaskId()).name());
        f.holdDrain = false;
        assertTrue(receiver.accept(f.request, drain, validator.validate(drain, f.request)));
        assertEquals(List.of(physical), observed);
        assertTrue(f.tracker.acknowledgesReportPublication(drain));
        assertEquals(List.of(attempt.getQueryOrJobId(), attempt.getQueryOrJobId()), progress);
        assertEquals(Result.SIGNALLED, wakeup.await(0));
        assertEquals(Optional.of(physical), f.tracker.executionDrainReceipt(attempt.getTaskId()));
        assertTrue(f.tracker.isRetiredDrainedAttempt(attempt.getQueryOrJobId(), attempt.getTaskId(), drain.attempt()));
        assertTrue(f.tracker.getTaskRequest(attempt.getTaskId()) == null);
        assertEquals(Optional.of(receipt), f.adapter.advanceOwned(f.work, f.anchor, () -> {
            throw new AssertionError("Settled original must not select another worker");
        }, () -> false, () -> {}));
        assertEquals(List.of("stage-output", "local-retain", "local-retain"), f.calls);
    }

    private static final class Fixture implements CompactionStageJournal, TaskDispatcher {
        @Override
        public Optional<CanonicalRequest> originalRequest(CompactionStageCodec.Work work) {
            return bound && !drained ? Optional.of(new CanonicalRequest(request.canonicalBytes())) : Optional.empty();
        }

        @Override
        public Optional<StageEvidence> stageEvidence(CompactionStageCodec.Work work) {
            var groupAttemptId = work.attempt().attemptId();
            stageEvidenceReads++;
            if (retainedStages.containsKey(groupAttemptId)) {
                return Optional.of(retainedStages.get(groupAttemptId));
            }
            return Optional.ofNullable(stageOutput).map(output ->
                    new StageEvidence(request.taskRequest().toByteArray(),
                            output.reportAuthority().compactionOutput()));
        }

        private final List<String> calls = new ArrayList<>();
        private final List<UUID> originalReads = new ArrayList<>();
        private Runnable onOriginalRead = () -> {};
        private int stageEvidenceReads;
        private final java.util.Map<UUID, StageEvidence> retainedStages = new java.util.HashMap<>();
        private final CompactionStageCodec.Work work = work();
        private final Instant now = Instant.now();
        private final ExecutionAnchor anchor = new ExecutionAnchor(work.attempt().plan().run().runId().toString(),
                "leader", "leader-instance", 1, now, now.plusSeconds(600));
        private final org.pangrova.protocol.execution.identity.WorkerExecutionIdentity workerIdentity =
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        UUID.randomUUID().toString(), UUID.randomUUID().toString());
        private final SubmitTaskRequest request = request();
        private TaskStateEvent original;
        private TaskStateEvent stageOutput;
        private boolean bound;
        private boolean drained;
        private boolean holdAssociation;
        private boolean holdDrain;
        private boolean anyUnissued;
        private final java.util.Set<UUID> unissuedAttempts = new java.util.HashSet<>();
        private boolean originalWorkerAvailable;
        private boolean loseAcknowledgement;
        private boolean claimedElsewhere;
        private boolean foreignClaim;
        private boolean statusOnly;
        private boolean dispatchRetained;
        private boolean dispatchResolved;
        private int resolveCalls;

        @Override
        public void stage(TaskRequest selected, TaskStateEvent event) {
            assertEquals(request.taskRequest(), selected);
            stageOutput = event;
            calls.add("stage-output");
        }

        @Override
        public void drain(TaskRequest selected, byte[] receipt) {
            assertEquals(request.taskRequest(), selected);
            var attempt = selected.getAttempt();
            assertEquals(original.queryId(), attempt.getQueryOrJobId());
            assertEquals(original.taskId(), attempt.getTaskId());
            assertEquals(original.issuance().ownerIncarnation(), attempt.getExecutionOwner().getOwnerIncarnation());
            assertEquals(original.issuance().fencingToken(), attempt.getExecutionOwner().getFencingToken());
            org.pangrova.protocol.task.CanonicalExecutionDrainReports.decode(receipt, attempt);
            calls.add("local-retain");
            if (!holdDrain) drained = true;
        }

        @Override
        public boolean recover(CompactionStageCodec.Work selected, ExecutionAnchor next, long revision, byte[] body) {
            assertEquals(work, selected);
            assertEquals(successor(), next);
            assertEquals(17, revision);
            org.pangrova.protocol.task.CanonicalExecutionDrainReports.decode(body, request.taskRequest().getAttempt());
            drained = true;
            calls.add("retain");
            return true;
        }

        private final org.pangrova.coordinator.task.CoordinatorTaskTracker tracker = trackerForCurrentProcess();
        private final WorkerCompactionStageDispatcher adapter = new WorkerCompactionStageDispatcher(
                this, this, tracker);

        private org.pangrova.coordinator.task.CoordinatorTaskTracker trackerForCurrentProcess() {
            var selected = new org.pangrova.coordinator.task.CoordinatorTaskTracker();
            selected.installOriginalDispatchResolver(request -> {
                resolveCalls++;
                if (!dispatchRetained) return Optional.empty();
                return Optional.of(dispatchResolved);
            });
            return selected;
        }

        @Override
        public Optional<CompactionWorkerTaskAuthority.OriginalDispatch> retainOriginalDispatch(
                CompactionStageCodec.Work selected, byte[] canonicalRequest) {
            assertEquals(work, selected);
            assertEquals(request.taskRequest(), readTask(canonicalRequest));
            if (dispatchRetained || claimedElsewhere) return Optional.empty();
            dispatchRetained = true;
            return Optional.of(originalDispatch(canonicalRequest, statusOnly));
        }

        @Override
        public Optional<CompactionWorkerTaskAuthority.OriginalDispatch> resolveOriginalDispatch(
                CompactionStageCodec.Work selected) {
            assertEquals(work, selected);
            resolveCalls++;
            if (!dispatchRetained) return Optional.empty();
            return Optional.of(originalDispatch(request.canonicalBytes(), dispatchResolved));
        }

        private CompactionWorkerTaskAuthority.OriginalDispatch originalDispatch(byte[] canonicalRequest,
                boolean resolved) {
            var attempt = request.taskRequest().getAttempt();
            return new CompactionWorkerTaskAuthority.OriginalDispatch(
                    "original-operation", "original-attempt", "w-1", "localhost", 8080,
                    attempt.getExecutionOwner().getFencingToken() + (foreignClaim ? 1 : 0), canonicalRequest, resolved);
        }

        private static TaskRequest readTask(byte[] canonicalRequest) {
            try {
                return TaskRequest.parseFrom(canonicalRequest);
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new AssertionError(malformed);
            }
        }

        @Override
        public boolean enroll(CompactionIssuance issuance) {
            var event = issuance.event();
            var canonicalRequest = issuance.request().toByteArray();
            try {
                var seal = CanonicalTaskAdmissionSeals.create(TaskRequest.parseFrom(canonicalRequest));
                assertTrue(java.util.Arrays.equals(event.issuance().admissionSeal(), seal.toByteArray()));
            } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
                throw new AssertionError(failure);
            }
            calls.add("atomic-enrollment");
            if (holdAssociation) throw new IllegalStateException("Enrollment did not commit");
            original = event;
            bound = true;
            dispatchResolved = true;
            return true;
        }

        @Override
        public Optional<Original> original(CompactionStageCodec.Work selected) {
            var attemptId = selected.attempt().attemptId();
            originalReads.add(attemptId);
            onOriginalRead.run();
            if (retainedStages.containsKey(attemptId)) {
                // Represents the already compacted durable journal association in this fixture.
                return Optional.of(new Original(0, Optional.empty(), true, true));
            }
            if (anyUnissued || unissuedAttempts.contains(attemptId)) return Optional.empty();
            assertEquals(work.attempt().attemptId(), attemptId);
            return Optional.ofNullable(original).map(event -> new Original(17, Optional.of(event), bound, drained));
        }

        @Override
        public DispatchResult dispatch(SubmitTaskRequest submitted, WorkerInfo selected) {
            throw new AssertionError("The original request must already be bound");
        }

        @Override
        public Optional<WorkerInfo> originalWorker(TaskStateEvent issued) {
            assertEquals(original, issued);
            return originalWorkerAvailable ? Optional.of(worker()) : Optional.empty();
        }

        @Override
        public DispatchResult dispatchBound(SubmitTaskRequest submitted, WorkerInfo selected) {
            assertTrue(bound);
            assertEquals(original.workerId(), selected.workerId());
            assertEquals(request, submitted);
            calls.add("dispatch");
            if (loseAcknowledgement) {
                loseAcknowledgement = false;
                throw new org.pangrova.scheduler.api.exception.TaskDispatchException(
                        org.pangrova.scheduler.api.enums.ErrorCategory.NETWORK, selected.host(),
                        "Fixture interrupted before acknowledgement");
            }
            return new DispatchResult(selected.host(), submitted.taskRequest().getAttempt().getTaskId(), null);
        }

        @Override
        public CompletableFuture<SchedulerCancelResult> recoverTaskDrain(TaskStateEvent issued) {
            assertEquals(original, issued);
            calls.add("recover");
            var report = TaskReport.newBuilder().setAttempt(request.taskRequest().getAttempt())
                    .setState(TaskState.TASK_STATE_FINISHED)
                    .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                    .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
            return CompletableFuture.completedFuture(SchedulerCancelResult.drained(
                    CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report)));
        }

        private CompactionStage.Receipt retainFinishedGroup(CompactionStage.Attempt group) {
            var groupWork = new CompactionStageCodec.Work(work.catalog(), work.schemaName(), work.tableName(),
                    work.pageOrdinal(), group);
            var originalRequest = request.taskRequest();
            var groupRequest = originalRequest.toBuilder()
                    .setAttempt(originalRequest.getAttempt().toBuilder()
                            .setTaskId(CompactionWorkerTaskAuthority.taskId(group.attemptId())))
                    .setCompactionStage(CompactionStageCodec.encode(groupWork)).build();
            var output = new CompactionStage.Receipt(group.identity(),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex("output-" + group.group().ordinal()),
                    "output-" + group.group().ordinal(), 1, 10);
            var report = CompactionStageCodec.stageReport(groupRequest, output);
            retainedStages.put(group.attemptId(), new StageEvidence(groupRequest.toByteArray(),
                    new TaskStateEvent.CompactionOutput(group.attemptId(), output.outputInventorySha256(),
                            output.receiptReference(), output.outputFiles(), output.outputBytes(),
                            report.toByteArray())));
            return output;
        }

        private ExecutionAnchor successor() {
            return new ExecutionAnchor(anchor.executionId(), "new-leader", "new-instance",
                    2, now, now.plusSeconds(600));
        }

        private SubmitTaskRequest request() {
            var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(anchor.executionId())
                    .setTaskId(CompactionWorkerTaskAuthority.taskId(work.attempt().attemptId()))
                    .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                    .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                            .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()))
                    .setWorkerExecutionIdentity(workerIdentity.toProto());
            return SubmitTaskRequest.from(TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                    .setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                    .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor"))
                    .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                            .setJvmHeapBytes(4096).setObjectStoreReadBytes(4096).setObjectStoreWriteBytes(4096))
                    .setDeadlineEpochMs(now.plusSeconds(600).toEpochMilli())
                    .setCompactionStage(CompactionStageCodec.encode(work)).build());
        }

        private static CompactionStageCodec.Work work() {
            var source = new TableVersionToken("fixture", "1");
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
            var plan = new CompactionPlan(run, new TableIdentity("fixture", "physical", "/tmp/fixture", "schema"),
                    source, "a".repeat(64), new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
            var group = new CompactionPlan.Group(0,
                    new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.of(0)),
                    "d".repeat(64), "inventory", 1, 10, 4096);
            return new CompactionStageCodec.Work(CatalogExecutionBinding.newBuilder()
                    .setCatalogName("catalog").setConnectorProvider("fixture")
                    .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                    .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[] {1})).build(),
                    "schema", "table", 0, new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
        }

        private WorkerInfo worker() {
            return new WorkerInfo("w-1", "localhost", 8080, 0, 0,
                    org.pangrova.scheduler.api.enums.HealthState.ACTIVE, org.pangrova.common.enums.MemoryPressure.NONE,
                    0.1, 0, 4096, Instant.now(), 0.9, null, 2, null, List.of(), null,
                    TestWorkerInfoBuilder.canonicalInventory(), 0, workerIdentity,
                    null, false);
        }
    }
}
