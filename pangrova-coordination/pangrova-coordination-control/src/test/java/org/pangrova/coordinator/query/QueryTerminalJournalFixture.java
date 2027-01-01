package org.pangrova.coordinator.query;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.enums.JournalAdmissionOutcome;
import org.pangrova.persistence.query.api.exception.JournalWriteException;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.NonWritableChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/** Exercises the query journal SPI under blocked commits and failures of actual file writes. */
final class QueryTerminalJournalFixture implements AutoCloseable {
    private final Path directory;
    private final InMemoryExecutionAnchorStore anchors = new InMemoryExecutionAnchorStore();
    private final InMemoryQueryStateJournal journal = new InMemoryQueryStateJournal(50_000);
    private final Journal owner = new Journal();
    private final Map<UUID, QueryStateEvent> commits = new LinkedHashMap<>();
    private final ReentrantLock append = new ReentrantLock();
    private final Map<String, ReentrantLock> purges = new ConcurrentHashMap<>();
    private volatile boolean writable = true;
    private volatile boolean finishWritable = true;

    QueryTerminalJournalFixture() throws IOException {
        directory = Files.createTempDirectory("journal-owner-");
    }

    QueryStateJournal journal() { return owner; }
    InMemoryExecutionAnchorStore anchors() { return anchors; }

    static final class Blocker implements AutoCloseable {
        private final ReentrantLock lock;

        Blocker(ReentrantLock lock) {
            this.lock = lock;
            lock.lock();
        }

        @Override public void close() {
            if (lock.isHeldByCurrentThread()) lock.unlock();
        }
    }

    Blocker lockQueryInsert() { return new Blocker(append); }
    Blocker lockQueryRows(String queryId) { return new Blocker(purgeLock(queryId)); }
    boolean insertWaitingOnActualLock() { return append.hasQueuedThreads(); }
    boolean purgeWaitingOnActualLock() { return purges.values().stream().anyMatch(ReentrantLock::hasQueuedThreads); }

    private ReentrantLock purgeLock(String queryId) {
        return purges.computeIfAbsent(queryId, ignored -> new ReentrantLock());
    }

    void denyQueryInsert() { writable = false; }
    void allowQueryInsert() { writable = true; }
    void denyFinishedQueryInsert() { finishWritable = false; }
    void allowFinishedQueryInsert() { finishWritable = true; }

    private Path record(UUID id) { return directory.resolve(id.toString()); }

    List<QueryStateEvent> committedEvents(String queryId) {
        synchronized (anchors) {
            return commits.entrySet().stream().filter(entry -> queryId.equals(entry.getValue().queryId()))
                    .map(entry -> {
                        try {
                            return CanonicalJsonMapper.readValue(Files.readAllBytes(record(entry.getKey())),
                                    QueryStateEvent.class);
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    }).toList();
        }
    }

    long terminalWrites(String queryId, String state) {
        return committedEvents(queryId).stream().filter(event -> event.state().equals(state)).count();
    }

    long queryRows(String queryId) {
        synchronized (anchors) {
            return journal.latestQueryEvent(queryId).isEmpty() ? 0 : committedEvents(queryId).size();
        }
    }

    private void checkOwner(QueryStateEvent event, ExecutionAnchor grant) {
        if (grant == null) return;
        if (!grant.executionId().equals(event.queryId()) || !grant.ownerId().equals(event.context().coordinatorId())
                || anchors.current(event.queryId()).filter(current -> current.ownerId().equals(grant.ownerId())
                && current.ownerIncarnation().equals(grant.ownerIncarnation())
                && current.fencingToken() == grant.fencingToken()).isEmpty()) {
            throw new JournalWriteException("Journal ownership changed", null,
                    JournalAdmissionOutcome.REJECTED_BEFORE_TRANSFER);
        }
    }

    private void stage(QueryStateEvent event, Path staging) throws IOException {
        var bytes = ByteBuffer.wrap(CanonicalJsonMapper.writeValueAsBytes(event));
        boolean allowed = writable && (finishWritable || !"FINISHED".equals(event.state()));
        try (var channel = FileChannel.open(staging, allowed ? StandardOpenOption.WRITE : StandardOpenOption.READ)) {
            while (bytes.hasRemaining()) channel.write(bytes);
            channel.force(true);
        }
    }

    private QueryAcceptanceAdmission commit(QueryStateEvent event, ExecutionAnchor grant, boolean acceptance) {
        append.lock();
        try {
            synchronized (anchors) {
                var id = event.context().eventId();
                Path staging = Files.createTempFile(directory, "staging-", ".tmp");
                try {
                    stage(event, staging);
                    checkOwner(event, grant);
                    QueryAcceptanceAdmission result = null;
                    if (acceptance) {
                        result = journal.acceptQuerySync(event);
                        if (!result.newExecution()) return result;
                    } else {
                        journal.appendQueryEventSync(event);
                    }
                    if (!commits.containsKey(id)) {
                        Files.move(staging, record(id), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                        commits.put(id, event);
                    }
                    return result;
                } finally {
                    Files.deleteIfExists(staging);
                }
            }
        } catch (IOException | NonWritableChannelException failure) {
            throw new JournalWriteException("Journal commit failed for " + event.state(), failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        } finally {
            append.unlock();
        }
    }

    private final class Journal implements QueryStateJournal {
        @Override public void appendQueryEvent(QueryStateEvent event) { appendQueryEventSync(event); }
        @Override public void appendQueryEventSync(QueryStateEvent event) { commit(event, null, false); }
        @Override public void appendOwnedTerminalSync(QueryStateEvent event, ExecutionAnchor owner) {
            QueryStateJournal.requireOwnedTerminal(event, owner);
            commit(event, owner, false);
        }
        @Override public QueryAcceptanceAdmission acceptQuerySync(QueryStateEvent event) {
            return commit(event, null, true);
        }
        @Override public void appendFencedAdmissionSync(QueryStateEvent event, ExecutionAnchor owner) {
            commit(event, owner, false);
        }
        @Override public QueryAcceptanceAdmission acceptFencedQuerySync(QueryStateEvent event, ExecutionAnchor owner) {
            return commit(event, owner, true);
        }
        @Override public Optional<QueryAcceptance> findAcceptance(String principal, String digest) {
            return journal.findAcceptance(principal, digest);
        }
        @Override public void appendTaskEvent(TaskStateEvent event) { journal.appendTaskEvent(event); }
        @Override public void appendTaskEventSync(TaskStateEvent event) { journal.appendTaskEventSync(event); }
        @Override public void appendTaskIssuancesSync(List<TaskStateEvent> events) {
            journal.appendTaskIssuancesSync(events);
        }
        @Override public Optional<QueryStateEvent> latestQueryEvent(String queryId) {
            return journal.latestQueryEvent(queryId);
        }
        @Override public Optional<String> latestQueryStateForPrincipal(String queryId, String principal) {
            return journal.latestQueryStateForPrincipal(queryId, principal);
        }
        @Override public void purgeExpiredAcceptances() { journal.purgeExpiredAcceptances(); }
        @Override public void purgeQuery(String queryId) {
            var lock = purgeLock(queryId);
            lock.lock();
            try {
                synchronized (anchors) {
                    journal.purgeQuery(queryId);
                }
            } finally {
                lock.unlock();
            }
        }
        @Override public boolean isDrained() { return journal.isDrained(); }
        @Override public void close() { journal.close(); }
    }

    @Override public void close() throws IOException {
        owner.close();
        try (var files = Files.list(directory)) {
            for (Path file : files.toList()) Files.delete(file);
        }
        Files.delete(directory);
    }
}
