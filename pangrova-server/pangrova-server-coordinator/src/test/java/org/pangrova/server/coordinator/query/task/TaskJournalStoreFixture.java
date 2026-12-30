package org.pangrova.server.coordinator.query.task;

import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.task.TaskJournalEventContext;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.server.coordinator.testinfra.ObservedQueryJournal;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

/** Single-process journal admission and the synchronous HTTP report barrier. */
final class TaskJournalStoreFixture implements AutoCloseable {
    static final String COORDINATOR_ID = "report-coordinator";
    private final InMemoryExecutionAnchorStore anchors = new InMemoryExecutionAnchorStore();
    private final HighAvailabilityCoordinationService authority = new HighAvailabilityCoordinationService(
            new InMemoryDistributedLease(), anchors);
    private final Blocker blocker = new Blocker();
    private final Journal observations = new Journal();
    final AtomicInteger retirements = new AtomicInteger();

    TaskJournalStoreFixture() {
        authority.start(COORDINATOR_ID);
    }

    QueryStateJournal journal() { return observations; }
    HighAvailabilityCoordinationService authority() { return authority; }
    Blocker blockTaskReportInserts() { return blocker; }
    boolean actualInsertWaiting() { return blocker.waiting.get() > 0; }
    int separatePurges() { return observations.explicitPurges.get(); }

    int committed(TaskStatusReport report, TaskAttemptId issuedAttempt) {
        var context = TaskJournalEventContext.create(issuedAttempt, report.reportSequence(), report.timestampMs());
        return Math.toIntExact(observations.taskRecords().stream().filter(event ->
                event.taskId().equals(report.taskId()) && event.state().equals(report.state())
                        && event.reportSequence() == report.reportSequence() && event.context().equals(context)
                        && event.queryId().equals(report.queryId()) && event.workerId().equals(report.workerId())
                        && event.stageId() == report.stageId()).count());
    }

    List<String> queryStates(String queryId) {
        return observations.queryRecords().stream().filter(event -> event.queryId().equals(queryId))
                .map(QueryStateEvent::state).toList();
    }

    List<String> taskStates(String queryId) {
        return observations.taskRecords().stream().filter(event -> event.queryId().equals(queryId))
                .map(TaskStateEvent::state).toList();
    }

    final class Journal extends ObservedQueryJournal {
        List<TaskStateEvent> taskRecords() { return List.copyOf(tasks); }
        List<QueryStateEvent> queryRecords() { return List.copyOf(queries); }

        @Override public void appendTaskEventSync(TaskStateEvent event) {
            if (event.issuance() == null) blocker.awaitCommit();
            super.appendTaskEventSync(event);
        }

        @Override public Optional<Predicate<ExecutionAnchor>> durableRetirement() {
            return Optional.of(anchor -> {
                synchronized (anchors) {
                    if (!anchors.release(anchor)) return false;
                    retirements.incrementAndGet();
                    return true;
                }
            });
        }
    }

    static final class Blocker implements AutoCloseable {
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicInteger waiting = new AtomicInteger();

        void awaitCommit() {
            waiting.incrementAndGet();
            try {
                if (!release.await(15, TimeUnit.SECONDS)) throw new IllegalStateException("Commit barrier expired");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Journal admission interrupted", interrupted);
            } finally {
                waiting.decrementAndGet();
            }
        }

        void rollback() { release.countDown(); }
        @Override public void close() { rollback(); }
    }

    @Override public void close() {
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, observations::close, authority::close);
    }
}
