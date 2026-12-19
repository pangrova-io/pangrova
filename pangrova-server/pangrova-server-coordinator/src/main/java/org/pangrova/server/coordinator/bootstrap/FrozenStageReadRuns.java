package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.file.importing.FrozenStageReadCoordinator;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.FrozenStageFilePage;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadCommand;
import org.pangrova.protocol.stage.FrozenStageReadSourceExchange;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/** Bounded reverse lookup for in-flight original FILE reads, not a replacement for durable ownership. */
@Internal
final class FrozenStageReadRuns {
    private record Run(FrozenStageReadCommand command, FrozenStageReadSourceEndpoint.Original original,
            Runnable requireCurrent, Supplier<List<FrozenStageFile>> claim, Runnable checkClaim,
            LongConsumer recordJoined, Runnable recordStopped, Runnable recordDrained,
            AtomicReference<List<FrozenStageFile>> claimedRoster) {}

    private final ConcurrentHashMap<UUID, Run> active = new ConcurrentHashMap<>();
    private final Semaphore permits;

    FrozenStageReadRuns(int maxActive) {
        if (maxActive <= 0) throw new IllegalArgumentException("A finite active FILE read limit is required");
        permits = new Semaphore(maxActive);
    }

    FrozenStageReadCommand.Observation dispatch(StageImportStore store, TaskStateEvent issued,
            FrozenStageReadAssignment read, UserIdentity actor, FrozenStageReadCoordinator.Transport transport) {
        var scope = hold(store, issued, read, actor);
        try {
            return transport.read(issued, read);
        } finally {
            scope.close();
        }
    }

    private Lease hold(StageImportStore store, TaskStateEvent issued, FrozenStageReadAssignment read,
            UserIdentity actor) {
        if (issued.issuance() == null || !"SCHEDULED".equals(issued.state())
                || !issued.queryId().equals(read.parent().executionId())
                || !issued.taskId().equals(read.seal().getAttempt().getTaskId())
                || !Arrays.equals(issued.issuance().admissionSeal(), read.seal().toByteArray())) {
            throw new IllegalArgumentException("A FILE read needs the original durable task issuance");
        }
        var command = FrozenStageReadCommand.from(issued.context().eventId(), read);
        var proof = new StageImportAccess.OriginalIssuance(command.issuanceEventId(), command.admissionSha256(),
                issued.issuance().admissionSeal());
        var issue = new StageImportAccess.FrozenReadIssue(issued.workerId(), issued.taskId(), read.maxReadBytes(),
                proof);
        return hold(command, new FrozenStageReadSourceEndpoint.Original(issued.workerId(), read),
                () -> store.requireIssuedFrozenExactRoster(read.importId(), read.manifestSha256(), issue,
                        actor, read.parent()),
                () -> store.claimIssuedFrozenExactRoster(read.importId(), read.manifestSha256(), issue,
                        actor, read.parent()),
                () -> store.requireLiveFrozenRead(read.importId(), read.manifestSha256(), issue,
                        actor, read.parent()),
                bytes -> store.recordFrozenReadback(read.importId(), read.manifestSha256(), issue, bytes,
                        actor, read.parent()),
                () -> store.recordFrozenReadStoppedBeforeStorage(read.importId(), read.manifestSha256(), issue,
                        actor, read.parent()),
                () -> store.recordFrozenReadStoppedAfterStorageJoined(read.importId(), read.manifestSha256(), issue,
                        actor, read.parent()));
    }

    Lease hold(FrozenStageReadCommand command, FrozenStageReadSourceEndpoint.Original original,
            Runnable current, Supplier<List<FrozenStageFile>> claim, Runnable checkClaim, LongConsumer recordJoined) {
        return hold(command, original, current, claim, checkClaim, recordJoined,
                () -> { throw new IllegalStateException("Original FILE stop receipt is not installed"); });
    }

    Lease hold(FrozenStageReadCommand command, FrozenStageReadSourceEndpoint.Original original,
            Runnable current, Supplier<List<FrozenStageFile>> claim, Runnable checkClaim, LongConsumer recordJoined,
            Runnable recordStopped) {
        return hold(command, original, current, claim, checkClaim, recordJoined, recordStopped,
                () -> { throw new IllegalStateException("Original FILE drain receipt is not installed"); });
    }

    Lease hold(FrozenStageReadCommand command, FrozenStageReadSourceEndpoint.Original original,
            Runnable current, Supplier<List<FrozenStageFile>> claim, Runnable checkClaim, LongConsumer recordJoined,
            Runnable recordStopped, Runnable recordDrained) {
        if (!command.equals(FrozenStageReadCommand.from(command.issuanceEventId(), original.assignment()))) {
            throw new IllegalArgumentException("FILE read scope does not match its original issuance");
        }
        var run = new Run(command, original, Objects.requireNonNull(current), Objects.requireNonNull(claim),
                Objects.requireNonNull(checkClaim), Objects.requireNonNull(recordJoined),
                Objects.requireNonNull(recordStopped), Objects.requireNonNull(recordDrained), new AtomicReference<>());
        if (!permits.tryAcquire()) throw new IllegalStateException("Original FILE read capacity reached");
        boolean installed = false;
        try {
            run.requireCurrent().run();
            if (active.putIfAbsent(command.issuanceEventId(), run) != null) {
                throw new IllegalStateException("The original FILE read is already active");
            }
            installed = true;
            return new Lease(run);
        } finally {
            if (!installed) permits.release();
        }
    }

    FrozenStageReadSourceEndpoint.Original requireOriginal(IssuedCompactionStages.Peer peer,
            FrozenStageReadCommand command) {
        var run = originalRun(peer, command);
        run.requireCurrent().run();
        requireStillActive(run);
        return run.original();
    }

    FrozenStageReadSourceExchange.Claimed claim(IssuedCompactionStages.Peer peer, FrozenStageReadCommand command) {
        var run = originalRun(peer, command);
        var claimed = List.copyOf(run.claim().get());
        if (claimed.size() != run.original().assignment().expectedFiles()
                || !run.claimedRoster().compareAndSet(null, claimed)) {
            throw new IllegalStateException("Claimed FILE roster differs from the original admission");
        }
        requireStillActive(run);
        return new FrozenStageReadSourceExchange.Claimed(command);
    }

    FrozenStageReadSourceExchange.Claimed checkClaim(IssuedCompactionStages.Peer peer, FrozenStageReadCommand command) {
        var run = originalRun(peer, command);
        run.checkClaim().run();
        requireStillActive(run);
        return new FrozenStageReadSourceExchange.Claimed(command);
    }

    FrozenStageReadCommand.Observation recordJoined(IssuedCompactionStages.Peer peer,
            FrozenStageReadCommand.Observation observation) {
        var command = new FrozenStageReadCommand(observation.issuanceEventId(), observation.admissionSha256());
        var run = originalRun(peer, command);
        observation.require(command, run.original().assignment().maxReadBytes());
        if (run.claimedRoster().get() == null) {
            throw new IllegalStateException("No original FILE claim to join");
        }
        requireStillActive(run);
        // Persistence fences the original and makes exact repeat acknowledgements idempotent.
        run.recordJoined().accept(observation.verifiedBytes());
        return observation;
    }

    FrozenStageReadSourceExchange.StoppedBeforeStorage recordStopped(IssuedCompactionStages.Peer peer,
            FrozenStageReadSourceExchange.StoppedBeforeStorage stopped) {
        var run = originalRun(peer, stopped.command());
        if (run.claimedRoster().get() == null) throw new IllegalStateException("No original FILE claim to stop");
        requireStillActive(run);
        run.recordStopped().run();
        return stopped;
    }

    FrozenStageReadSourceExchange.StoppedAfterStorageJoined recordDrained(IssuedCompactionStages.Peer peer,
            FrozenStageReadSourceExchange.StoppedAfterStorageJoined drained) {
        var run = originalRun(peer, drained.command());
        if (run.claimedRoster().get() == null) throw new IllegalStateException("No original FILE claim to drain");
        requireStillActive(run);
        run.recordDrained().run();
        return drained;
    }

    FrozenStageFilePage page(IssuedCompactionStages.Peer peer, FrozenStageReadSourceExchange.PageRequest request) {
        var run = originalRun(peer, request.command());
        var roster = run.claimedRoster().get();
        int offset = request.offset();
        if (roster == null || offset >= roster.size()) {
            throw new IllegalStateException("Frozen FILE page has no current claimed member");
        }
        run.checkClaim().run();
        requireStillActive(run);
        var command = request.command();
        int end = Math.min(offset + FrozenStageReadSourceExchange.PAGE_SIZE, roster.size());
        return new FrozenStageFilePage(command.issuanceEventId(), command.admissionSha256(), offset, roster.size(),
                roster.subList(offset, end));
    }

    private Run originalRun(IssuedCompactionStages.Peer peer, FrozenStageReadCommand command) {
        var run = active.get(command.issuanceEventId());
        if (run == null || !run.command().equals(command)) {
            throw new IllegalStateException("No exact live original FILE read");
        }
        var original = run.original();
        if (!peer.id().equals(original.workerId()) || !peer.identity().toProto().equals(
                original.assignment().seal().getAttempt().getWorkerExecutionIdentity())) {
            throw new IllegalArgumentException("Worker is not assigned the original frozen FILE read");
        }
        return run;
    }

    private void requireStillActive(Run run) {
        if (active.get(run.command().issuanceEventId()) != run) {
            throw new IllegalStateException("Original FILE read retired during lookup");
        }
    }

    final class Lease implements AutoCloseable {
        private final Run owner;

        private Lease(Run owner) { this.owner = owner; }

        @Override public void close() {
            if (active.remove(owner.command().issuanceEventId(), owner)) permits.release();
        }
    }
}
