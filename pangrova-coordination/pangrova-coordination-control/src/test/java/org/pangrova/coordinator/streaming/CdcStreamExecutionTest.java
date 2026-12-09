package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.protocol.rest.data.WriteResultDescriptor;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.CdcEventTime;
import org.pangrova.protocol.v2.CdcEventTimeReport;
import org.pangrova.protocol.v2.CdcRangeEventTime;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcStreamExecutionTest {
    private static final long TEST_DEADLINE = 4_102_444_800_000L;

    @Test
    void dispatchesCollectsPublishesAndThenAcknowledgesOffsets() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var publisher = new java.util.ArrayList<WriteCommitEntry>();
        var acked = new java.util.ArrayList<CdcSourceCommitIdentity>();
        var acknowledgements = new java.util.ArrayList<String>();
        var observed = new CdcTaskPlanner.SourceOffsets(inventory());
        var plan = CdcTaskPlanner.plan(stream(), observed, writePlan(),
                Map.of(new TopicPartitionOffset("orders", 0), 0L), 100L, 100L, 1, attempt(), security(), grant(),
                4_102_444_800_000L, "uuid", 42L);
        var dispatcher = (CdcTaskDispatchPort) task -> {
            String queryId = task.getAttempt().getQueryOrJobId();
            String taskId = task.getAttempt().getTaskId();
            tracker.registerTask(queryId, taskId);
            tracker.markScheduled(queryId, taskId);
            var submitted = SubmitTaskRequest.from(task);
            tracker.registerTaskRequest(taskId, submitted);
            var report = report(task);
            assertThat(completions.accept(submitted, report, canonical(task))).isTrue();
        };
        var execution = new CdcStreamExecution(dispatcher, completions, journal,
                publisher::add, (s, fingerprint) -> {
                    assertThat(journal.isCommitted("query")).isTrue();
                    acked.add(s);
                    acknowledgements.add(fingerprint);
                },
                Duration.ofSeconds(2), Optional.empty());

        WriteCommitEntry intent = execution.execute(plan, writePlan(), stream(),
                new Session(), 42L, 1_000L, "coordinator", "process", 7L, CdcStreamExecutionTest::inventory);

        assertThat(publisher).containsExactly(intent);
        assertThat(journal.isCommitted(intent.queryId())).isTrue();
        assertThat(acked).containsExactly(intent.cdcSource());
        assertThat(acknowledgements).containsExactly(intent.commitFingerprint());
        assertThat(completions.activeWaiterCount()).isZero();
        plan.requireCommittedSource(intent.cdcSource());
        assertThat(intent.cdcSource().eventTimeEvidence().orElseThrow().ranges()).singleElement().satisfies(range -> {
            assertThat(range.range()).isEqualTo(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 10));
            assertThat(range.consumedRecords()).isEqualTo(10);
            assertThat(range.earliest()).contains(Instant.ofEpochSecond(-1L, 12345));
        });
    }

    @Test
    void independentAppendPartitionsStageInABoundedWindowAndPublishInPlanOrder() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var append = appendPlan();
        var stream = appendStream();
        var source = new CdcSourceInventory("kafka", "fixture-physical-source", List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 0, 2),
                new CdcSourceInventory.PartitionExtent("orders", 1, 0, 2),
                new CdcSourceInventory.PartitionExtent("orders", 2, 0, 2)));
        var plan = CdcTaskPlanner.plan(stream, new CdcTaskPlanner.SourceOffsets(source), append,
                Map.of(new TopicPartitionOffset("orders", 0), 0L, new TopicPartitionOffset("orders", 1), 0L,
                        new TopicPartitionOffset("orders", 2), 0L), 10, 10, 1, attempt(), security(), grant(),
                TEST_DEADLINE, "uuid", 42L);
        assertThat(plan.tasks()).hasSize(3);
        var widths = new java.util.ArrayList<Integer>();
        var published = new java.util.ArrayList<WriteCommitEntry>();
        var acked = new java.util.ArrayList<CdcSourceCommitIdentity>();
        var execution = new CdcStreamExecution(task -> {
            widths.add(completions.activeWaiterCount());
            if (widths.size() == 2) {
                // The second terminal must release its slot while the first is still running.
                completeAppend(tracker, completions, task);
            } else if (widths.size() == 3) {
                completeAppend(tracker, completions, task);
                completeAppend(tracker, completions, plan.tasks().get(0));
            }
        }, completions, journal, published::add, (actual, hash) -> acked.add(actual),
                Duration.ofSeconds(2), Optional.empty());
        var entry = execution.execute(plan, append, stream, new Session(), 42, 1_000,
                "coordinator", "process", 7, () -> source);
        assertThat(widths).containsExactly(1, 2, 2);
        assertThat(entry.fragments()).extracting(bytes -> (int) bytes[0]).containsExactly(0, 1, 2);
        assertThat(published).containsExactly(entry);
        assertThat(acked).containsExactly(entry.cdcSource());
        assertThat(completions.activeWaiterCount()).isZero();
    }

    @Test
    void blockedPartitionDoesNotStopIndependentRangesAndPublicationKeepsOriginalOrder() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var append = appendPlan();
        var stream = appendStream();
        var source = new CdcSourceInventory("kafka", "fixture-physical-source", List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 0, 4),
                new CdcSourceInventory.PartitionExtent("orders", 1, 0, 2),
                new CdcSourceInventory.PartitionExtent("orders", 2, 0, 2)));
        var plan = CdcTaskPlanner.plan(stream, new CdcTaskPlanner.SourceOffsets(source), append,
                Map.of(new TopicPartitionOffset("orders", 0), 0L, new TopicPartitionOffset("orders", 1), 0L,
                        new TopicPartitionOffset("orders", 2), 0L), 2, 10, 1, attempt(), security(), grant(),
                TEST_DEADLINE, "uuid", 42L);
        assertThat(plan.tasks()).hasSize(4);
        var dispatched = new java.util.ArrayList<Integer>();
        var widths = new java.util.ArrayList<Integer>();
        var published = new java.util.ArrayList<WriteCommitEntry>();
        var acked = new java.util.ArrayList<CdcSourceCommitIdentity>();
        var execution = new CdcStreamExecution(task -> {
            int ordinal = task.getAttempt().getPartitionId();
            dispatched.add(ordinal);
            widths.add(completions.activeWaiterCount());
            if (ordinal == 2 || ordinal == 1) {
                completeAppend(tracker, completions, task);
            } else if (ordinal == 3) {
                completeAppend(tracker, completions, task);
                completeAppend(tracker, completions, plan.tasks().get(0));
            }
        }, completions, journal, published::add, (actual, hash) -> acked.add(actual),
                Duration.ofSeconds(2), Optional.empty());
        var entry = execution.execute(plan, append, stream, new Session(), 42, 1_000,
                "coordinator", "process", 7, () -> source);
        assertThat(dispatched).containsExactly(0, 2, 3, 1);
        assertThat(widths).containsExactly(1, 2, 2, 2);
        assertThat(entry.fragments()).extracting(bytes -> (int) bytes[0]).containsExactly(0, 1, 2, 3);
        assertThat(published).containsExactly(entry);
        assertThat(acked).containsExactly(entry.cdcSource());
        assertThat(completions.activeWaiterCount()).isZero();
    }

    @Test
    void adjacentRangesOnOnePartitionRemainSerialEvenForAppend() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var source = inventory();
        var stream = appendStream();
        var append = appendPlan();
        var plan = CdcTaskPlanner.plan(stream, new CdcTaskPlanner.SourceOffsets(source), append,
                Map.of(new TopicPartitionOffset("orders", 0), 0L), 5L, 10L, 1,
                attempt(), security(), grant(), TEST_DEADLINE, "uuid", 42L);
        var widths = new java.util.ArrayList<Integer>();
        var execution = new CdcStreamExecution(task -> {
            widths.add(completions.activeWaiterCount());
            completeAppend(tracker, completions, task);
        }, completions, new InMemoryWriteCommitJournal(), intent -> {}, (actual, hash) -> {},
                Duration.ofSeconds(2), Optional.empty());
        execution.execute(plan, append, stream, new Session(), 42, 1_000,
                "coordinator", "process", 7, () -> source);
        assertThat(widths).containsExactly(1, 1);
    }

    @Test
    void siblingDispatchFailureDetachesWaitersWithoutPublishingOrRetiringIssuedWork() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var stream = appendStream();
        var append = appendPlan();
        var source = new CdcSourceInventory("kafka", "fixture-physical-source", List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 0, 1),
                new CdcSourceInventory.PartitionExtent("orders", 1, 0, 1)));
        var plan = CdcTaskPlanner.plan(stream, new CdcTaskPlanner.SourceOffsets(source), append,
                Map.of(new TopicPartitionOffset("orders", 0), 0L, new TopicPartitionOffset("orders", 1), 0L),
                10, 10, 1, attempt(), security(), grant(), TEST_DEADLINE, "uuid", 42L);
        var issued = plan.tasks().get(0);
        var receipt = SubmitTaskRequest.from(issued);
        var id = issued.getAttempt().getTaskId();
        var execution = new CdcStreamExecution(task -> {
            if (!task.equals(issued)) {
                throw new IllegalStateException("second Worker dispatch failed");
            }
            tracker.registerTask("query", id);
            tracker.markScheduled("query", id);
            tracker.registerTaskRequest(id, receipt);
        }, completions, journal, intent -> { throw new AssertionError("partial publication"); },
                (actual, hash) -> { throw new AssertionError("partial checkpoint"); },
                Duration.ofSeconds(2), Optional.empty());
        assertThatThrownBy(() -> execution.execute(plan, append, stream, new Session(), 42, 1_000,
                "coordinator", "process", 7, () -> source)).hasMessage("second Worker dispatch failed");
        assertThat(completions.activeWaiterCount()).isZero();
        assertThat(tracker.getTaskRequest(id)).isEqualTo(receipt);
        assertThat(tracker.executionDrainReceipt(id)).isEmpty();
        assertThat(completions.accept(receipt, report(issued), canonical(issued))).isTrue();
        assertThat(tracker.executionDrainReceipt(id)).contains(canonical(issued));
        assertThat(journal.getEntry("query")).isEmpty();
    }

    private static StreamState appendStream() {
        return stream().toBuilder().streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT")).build();
    }

    private static CdcWriteAuthority.CdcWritePlan appendPlan() {
        var ordinary = writePlan();
        return new CdcWriteAuthority.CdcWritePlan(new ConnectorOutputTableHandle() {
            @Override public String writeMode() { return "INSERT"; }
        }, ordinary.writeBinding(), ordinary.authorizationReceipt(),
                new org.pangrova.coordinator.query.task.write.WriteAllocationIntent("INSERT", Map.of()));
    }

    private static void completeAppend(CoordinatorTaskTracker tracker, CdcTaskCompletionRegistry completions,
            org.pangrova.protocol.v2.TaskRequest task) {
        var attempt = task.getAttempt();
        String id = attempt.getTaskId();
        tracker.registerTask(attempt.getQueryOrJobId(), id);
        tracker.markScheduled(attempt.getQueryOrJobId(), id);
        var submitted = SubmitTaskRequest.from(task);
        tracker.registerTaskRequest(id, submitted);
        var descriptor = new WriteResultDescriptor(List.of(), 1, 10, new byte[0],
                List.of(new byte[]{(byte) attempt.getPartitionId()}));
        assertThat(completions.accept(submitted, report(task, descriptor), canonical(task))).isTrue();
    }

    @Test
    void remainingWaitUsesTheEarlierOfTheOriginalDeadlineAndLocalTaskTimeout() {
        var taskTimeout = Duration.ofSeconds(2);
        assertThat(CdcStreamExecution.remainingWait(TEST_DEADLINE - 3_000L, TEST_DEADLINE, taskTimeout))
                .isEqualTo(taskTimeout);
        assertThat(CdcStreamExecution.remainingWait(TEST_DEADLINE - 250L, TEST_DEADLINE, taskTimeout))
                .isEqualTo(Duration.ofMillis(250));
        assertThat(CdcStreamExecution.remainingWait(TEST_DEADLINE, TEST_DEADLINE, taskTimeout)).isZero();
    }

    @Test
    void completedFirstTaskDoesNotIssueAnotherAfterTheSharedPublicationDeadline() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var clock = new AtomicLong(TEST_DEADLINE - 1_000L);
        var plan = deadlinePlan(5L, TEST_DEADLINE);
        assertThat(plan.tasks()).hasSize(2);
        var dispatched = new java.util.ArrayList<String>();
        var execution = new CdcStreamExecution(task -> {
            dispatched.add(task.getAttempt().getTaskId());
            completeTask(tracker, completions, task);
            clock.set(TEST_DEADLINE);
        }, completions, journal, intent -> { throw new AssertionError("Incomplete publication"); },
                (source, fingerprint) -> { throw new AssertionError("Incomplete checkpoint"); },
                Duration.ofSeconds(2), Optional.empty(), clock::get);
        assertThatThrownBy(() -> execution.execute(plan, writePlan(), stream(), new Session(),
                42L, 1_000L, "coordinator", "process", 7L, CdcStreamExecutionTest::inventory))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("deadline exhausted before dispatch");
        assertThat(dispatched).containsExactly(plan.tasks().get(0).getAttempt().getTaskId());
        assertThat(tracker.getTaskRequest(plan.tasks().get(1).getAttempt().getTaskId())).isNull();
        assertThat(journal.getEntry("query")).isEmpty();
        assertThat(completions.activeWaiterCount()).isZero();
    }

    @Test
    void exactTerminalAlreadyAvailableAtDeadlineCanStillCommitItsCompletePublication() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var clock = new AtomicLong(TEST_DEADLINE - 1_000L);
        var plan = deadlinePlan(10L, TEST_DEADLINE);
        var published = new java.util.ArrayList<WriteCommitEntry>();
        var acknowledged = new java.util.ArrayList<CdcSourceCommitIdentity>();
        var execution = new CdcStreamExecution(task -> {
            completeTask(tracker, completions, task);
            clock.set(TEST_DEADLINE);
        }, completions, journal, published::add, (source, fingerprint) -> acknowledged.add(source),
                Duration.ofSeconds(2), Optional.empty(), clock::get);
        var intent = execution.execute(plan, writePlan(), stream(), new Session(),
                42L, 1_000L, "coordinator", "process", 7L, CdcStreamExecutionTest::inventory);
        assertThat(published).containsExactly(intent);
        assertThat(acknowledged).containsExactly(intent.cdcSource());
        assertThat(journal.isCommitted("query")).isTrue();
        assertThat(completions.activeWaiterCount()).isZero();
    }

    @Test
    void slowDispatchConsumesItsOriginalWaitBudgetButRetainsIssuedDrainAuthority() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var clock = new AtomicLong(TEST_DEADLINE - 1_000L);
        var plan = deadlinePlan(10L, TEST_DEADLINE);
        var task = plan.tasks().get(0);
        var submitted = SubmitTaskRequest.from(task);
        var taskId = task.getAttempt().getTaskId();
        var queryId = task.getAttempt().getQueryOrJobId();
        var execution = new CdcStreamExecution(request -> {
            tracker.registerTask(queryId, taskId);
            tracker.registerTaskRequest(taskId, submitted);
            tracker.bindDispatchTarget(submitted, org.pangrova.coordinator.worker.TestWorkerInfoBuilder
                    .active("worker-1", "worker-host", 8080, 9090));
            tracker.enterTaskDispatch(submitted);
            tracker.markScheduled(queryId, taskId);
            clock.set(TEST_DEADLINE);
        }, completions, journal, intent -> { throw new AssertionError("Incomplete publication"); },
                (source, fingerprint) -> { throw new AssertionError("Incomplete checkpoint"); },
                Duration.ofSeconds(2), Optional.empty(), clock::get);
        assertThatThrownBy(() -> execution.execute(plan, writePlan(), stream(), new Session(),
                42L, 1_000L, "coordinator", "process", 7L, CdcStreamExecutionTest::inventory))
                .isInstanceOf(IllegalStateException.class)
                .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);
        assertThat(completions.activeWaiterCount()).isZero();
        assertThat(tracker.getTaskRequest(taskId)).isEqualTo(submitted);
        assertThat(tracker.executionDrainReceipt(taskId)).isEmpty();
        assertThat(completions.accept(submitted, report(task), canonical(task))).isTrue();
        assertThat(tracker.executionDrainReceipt(taskId)).contains(canonical(task));
        assertThat(journal.getEntry(queryId)).isEmpty();
    }

    private static CdcTaskPlanner.CdcTaskPlan deadlinePlan(long rangeSize, long deadline) {
        return CdcTaskPlanner.plan(stream(), new CdcTaskPlanner.SourceOffsets(inventory()), writePlan(),
                Map.of(new TopicPartitionOffset("orders", 0), 0L), rangeSize, 10L, 1,
                attempt(), security(), grant(), deadline, "uuid", 42L);
    }

    private static void completeTask(CoordinatorTaskTracker tracker, CdcTaskCompletionRegistry completions,
            org.pangrova.protocol.v2.TaskRequest task) {
        String queryId = task.getAttempt().getQueryOrJobId();
        String taskId = task.getAttempt().getTaskId();
        tracker.registerTask(queryId, taskId);
        tracker.markScheduled(queryId, taskId);
        var submitted = SubmitTaskRequest.from(task);
        tracker.registerTaskRequest(taskId, submitted);
        assertThat(completions.accept(submitted, report(task), canonical(task))).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void oneMissingTypedTaskResultCannotBeMaskedByAnotherCompletedTask(boolean missingResult) {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var observed = new CdcTaskPlanner.SourceOffsets(inventory());
        var plan = CdcTaskPlanner.plan(stream(), observed, writePlan(),
                Map.of(new TopicPartitionOffset("orders", 0), 0L), 5L, 10L, 1,
                attempt(), security(), grant(), 4_102_444_800_000L, "uuid", 42L);
        assertThat(plan.tasks()).hasSize(2);
        var dispatcher = (CdcTaskDispatchPort) task -> {
            var taskId = task.getAttempt().getTaskId();
            tracker.registerTask(task.getAttempt().getQueryOrJobId(), taskId);
            tracker.markScheduled(task.getAttempt().getQueryOrJobId(), taskId);
            var submitted = SubmitTaskRequest.from(task);
            tracker.registerTaskRequest(taskId, submitted);
            var report = task.getAttempt().getPartitionId() == 0 ? report(task)
                    : report(task, missingResult ? null : new WriteResultDescriptor(
                            List.of(), 0, 0, new byte[0], List.of()));
            assertThat(completions.accept(submitted, report, canonical(task))).isTrue();
        };
        var execution = new CdcStreamExecution(dispatcher, completions, journal,
                intent -> { throw new AssertionError("Missing range cannot publish"); },
                (source, fingerprint) -> { throw new AssertionError("Missing range cannot acknowledge"); },
                Duration.ofSeconds(2), Optional.empty());
        assertThatThrownBy(() -> execution.execute(plan, writePlan(), stream(), new Session(),
                42L, 1_000L, "coordinator", "process", 7L, CdcStreamExecutionTest::inventory))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("no typed connector commit fragment");
        assertThat(journal.getEntry("query")).isEmpty();
        assertThat(completions.activeWaiterCount()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void abandonedLocalWaitRetainsIssuedTaskAndRecordsLateDrain(boolean interrupt) {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var observed = new CdcTaskPlanner.SourceOffsets(inventory());
        var plan = CdcTaskPlanner.plan(stream(), observed, writePlan(),
                Map.of(new TopicPartitionOffset("orders", 0), 0L), 100L, 100L, 1,
                attempt(), security(), grant(), 4_102_444_800_000L, "uuid", 42L);
        var task = plan.tasks().get(0);
        var submitted = SubmitTaskRequest.from(task);
        var taskId = task.getAttempt().getTaskId();
        var queryId = task.getAttempt().getQueryOrJobId();
        var execution = new CdcStreamExecution(request -> {
            assertThat(completions.activeWaiterCount()).isOne();
            tracker.registerTask(queryId, taskId);
            tracker.registerTaskRequest(taskId, submitted);
            tracker.bindDispatchTarget(submitted, org.pangrova.coordinator.worker.TestWorkerInfoBuilder
                    .active("worker-1", "worker-host", 8080, 9090));
            tracker.enterTaskDispatch(submitted);
            tracker.markScheduled(queryId, taskId);
            if (interrupt) {
                Thread.currentThread().interrupt();
            }
        }, completions, journal,
                intent -> { throw new AssertionError("Abandoned wait cannot publish"); },
                (source, fingerprint) -> { throw new AssertionError("Abandoned wait cannot acknowledge"); },
                Duration.ofMillis(1), Optional.empty());
        try {
            assertThatThrownBy(() -> execution.execute(plan, writePlan(), stream(), new Session(),
                    42L, 1_000L, "coordinator", "process", 7L, CdcStreamExecutionTest::inventory))
                    .isInstanceOf(IllegalStateException.class)
                    .hasCauseInstanceOf(interrupt ? InterruptedException.class
                            : java.util.concurrent.TimeoutException.class);
            assertThat(Thread.currentThread().isInterrupted()).isEqualTo(interrupt);
        } finally {
            Thread.interrupted();
        }

        assertThat(completions.activeWaiterCount()).isZero();
        assertThat(tracker.getTaskRequest(taskId)).isEqualTo(submitted);
        assertThat(tracker.executionDrainReceipt(taskId)).isEmpty();
        var report = report(task);
        assertThat(completions.accept(submitted, report, canonical(task))).isTrue();
        assertThat(completions.activeWaiterCount()).isZero();
        assertThat(tracker.getTaskState(queryId, taskId).name()).isEqualTo("FINISHED");
        assertThat(tracker.executionDrainReceipt(taskId)).contains(canonical(task));
        assertThat(tracker.getTaskRequest(taskId)).isEqualTo(submitted);
        assertThat(journal.getEntry(queryId)).isEmpty();
    }

    @Test
    void dispatchFailureClosesWaiterWithoutRetiringTheExecution() {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var journal = new InMemoryWriteCommitJournal();
        var observed = new CdcTaskPlanner.SourceOffsets(inventory());
        var plan = CdcTaskPlanner.plan(stream(), observed, writePlan(),
                Map.of(new TopicPartitionOffset("orders", 0), 0L), 100L, 100L, 1,
                attempt(), security(), grant(), 4_102_444_800_000L, "uuid", 42L);
        var execution = new CdcStreamExecution(task -> {
            assertThat(completions.activeWaiterCount()).isOne();
            throw new IllegalStateException("Dispatch failed");
        }, completions, journal,
                intent -> { throw new AssertionError("Failed dispatch cannot publish"); },
                (source, fingerprint) -> { throw new AssertionError("Failed dispatch cannot acknowledge"); },
                Duration.ofSeconds(1), Optional.empty());
        assertThatThrownBy(() -> execution.execute(plan, writePlan(), stream(), new Session(),
                42L, 1_000L, "coordinator", "process", 7L, CdcStreamExecutionTest::inventory))
                .isInstanceOf(IllegalStateException.class).hasMessage("Dispatch failed");
        assertThat(completions.activeWaiterCount()).isZero();
        assertThat(journal.getEntry("query")).isEmpty();
    }

    private static CdcSourceInventory inventory() {
        return new CdcSourceInventory(stream().sourceProvider(), "fixture-physical-source",
                List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 0, 10)));
    }

    private static TaskStatusReport report(org.pangrova.protocol.v2.TaskRequest task) {
        return report(task, new WriteResultDescriptor(List.of(), 1, 10, new byte[0],
                List.of(new byte[]{3}, new byte[]{4})));
    }

    private static TaskStatusReport report(org.pangrova.protocol.v2.TaskRequest task, WriteResultDescriptor write) {
        var attempt = task.getAttempt();
        return new TaskStatusReport(attempt.getTaskId(), attempt.getQueryOrJobId(),
                attempt.getStageId(), attempt.getPartitionId(), "CDC_INGEST", "worker-1",
                "FINISHED", null, null, write, 1, 1, null, null,
                TaskAttemptDescriptor.from(attempt), canonical(task).toByteArray());
    }

    private static TaskReport canonical(org.pangrova.protocol.v2.TaskRequest task) {
        var binding = task.getCdcIngest();
        var eventTime = CdcEventTime.newBuilder().setEpochSeconds(-1).setNano(12345).build();
        var evidence = CdcEventTimeReport.newBuilder().setSourceProvider(binding.getSourceProvider())
                .setSourceIncarnation(binding.getSourceIncarnation()).setFormatId(binding.getFormatId());
        for (var range : binding.getRangesList()) {
            long count = range.getEndOffset() - range.getStartOffset();
            evidence.addRanges(CdcRangeEventTime.newBuilder().setRange(range)
                    .setConsumedRecords(count).setDecodedEnvelopes(count).setEarliest(eventTime).setLatest(eventTime));
        }
        return TaskReport.newBuilder().setAttempt(task.getAttempt()).setCdcEventTime(evidence)
                .setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                .setExecutionDrainState(org.pangrova.protocol.v2.ExecutionDrainState
                        .EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
    }

    private static TaskAttemptId attempt() {
        return TaskAttemptId.newBuilder().setQueryOrJobId("query").setTaskId("task")
                .setPlanEpoch(1).setFencingToken(7).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId("coordinator").setOwnerIncarnation("process")
                        .setFencingToken(7))
                .build();
    }

    private static SecurityContext security() {
        return SecurityContext.newBuilder().setTenantId("tenant-a")
                .setPrincipal("creator").build();
    }

    private static StageResourceGrant grant() {
        return StageResourceGrant.newBuilder().setGrantId("grant")
                .setCpuSlots(1).setNativeMemoryBytes(1_048_576).build();
    }

    private static StreamState stream() {
        return new StreamState("stream", "tenant-a", "checkpoint-1",
                StreamLifecycleState.RUNNING, "catalog.schema.target", "kafka",
                Map.of("topic", "orders"), "debezium-json",
                Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT,UPDATE,DELETE"),
                "creator", "coordinator-a", 2L, 1, null,
                0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
    }

    private static CdcWriteAuthority.CdcWritePlan writePlan() {
        var receipt = new WriteAuthorizationReceipt(new byte[]{1},
                new WriteDeclarationSnapshot(new QualifiedTableName("catalog", "schema", "target"),
                        "0".repeat(64), "0".repeat(64), false));
        return new CdcWriteAuthority.CdcWritePlan(new Handle(),
                WriteOutputBinding.newBuilder()
                        .setConnector(ConnectorWriteBinding.newBuilder()
                                .setOutputHandle(org.pangrova.protocol.v2.SerializedConnectorOutputHandle
                                        .newBuilder().setTypeUrl("fixture").setCodecVersion(1)
                                        .setPayload(com.google.protobuf.ByteString.copyFrom(new byte[]{2}))
                                        .setPayloadChecksum(org.pangrova.protocol.checksum.ProtocolChecksums
                                                .sha256(new byte[]{2}))
                                        .addWriteColumnNames("id")))
                        .build(),
                receipt, new org.pangrova.coordinator.query.task.write.WriteAllocationIntent(
                        "MERGE", Map.of()));
    }

    private static final class Handle implements ConnectorOutputTableHandle { }

    private static final class Session implements ConnectorSession {
        @Override public String getUser() { return "creator"; }
        @Override public Optional<String> getCatalog() { return Optional.of("catalog"); }
        @Override public Optional<String> getSchema() { return Optional.of("schema"); }
        @Override public Map<String, String> getProperties() {
            return Map.of("tenant_id", "tenant-a");
        }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    }
}
