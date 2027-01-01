package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;
import org.pangrova.query.api.journal.QueryStateEvent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardWatchEventKinds;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Isolated process observing the original owner's exact proposal before its first side effect. */
public final class OriginalShuffleCoordinatorMain {
    public static final String DIRECTORY = "pangrova.fixture.original-proposal";

    private OriginalShuffleCoordinatorMain() {}

    public static void main(String[] args) throws IOException {
        Path directory = Path.of(System.getProperty(DIRECTORY)).toRealPath();
        PangrovaCoordinatorMain.launch(args, bootstrap -> bootstrap.runningQuery().observeOriginalProposals(
                (grant, event, prior, next) -> {
                    var state = bootstrap.getQueryManager().getStateMachine(grant.executionId());
                    if (state == null || !grant.equals(state.journalGrant())) return;
                    var accepted = state.publishedJournalEvent().orElse(null);
                    if (accepted == null || !accepted.queryId().equals(grant.executionId())
                            || !accepted.context().coordinatorId().equals(grant.ownerId())) return;
                    try {
                        observe(directory, accepted, event, grant.fencingToken(), prior, next);
                    } catch (IOException failed) {
                        throw new UncheckedIOException(failed);
                    }
                }));
    }

    static void observe(Path directory, QueryStateEvent accepted, UUID event, long fence,
            ShuffleRecoveryEvidence prior, ShuffleRecoveryEvidence next) throws IOException {
        Path armed = directory.resolve("armed");
        String command;
        try {
            command = Files.readString(armed);
        } catch (NoSuchFileException disarmed) {
            return;
        }
        var fields = command.split(" ", -1);
        if (fields.length != 3) throw new IOException("Invalid isolated proposal command");
        var nonce = UUID.fromString(fields[0]);
        Sha256Digests.requireSha256(fields[1], "original key digest");
        if (!event.equals(accepted.context().eventId()) || !"QUEUED".equals(accepted.state())
                || accepted.acceptance() == null || !fields[1].equals(accepted.acceptance().idempotencyKeyDigest())
                || prior.getCheckpoint().isEmpty() || !prior.getCheckpoint().equals(next.getCheckpoint())) return;
        var checkpoint = JsonMapperFactory.shared().readTree(prior.getCheckpoint().newInput());
        int stage;
        switch (fields[2]) {
            case "RESULT" -> {
                stage = checkpoint.path("resultStage").asInt(-1);
                if (stage < 0 || next.getTasksCount() <= prior.getTasksCount()) return;
                var task = MetaShuffleIssuances.decode(next.getTasks(prior.getTasksCount()));
                if (task.stageId() != stage || !task.queryId().equals(accepted.queryId())
                        || task.issuance().fencingToken() != fence) return;
            }
            case "COMPUTE" -> {
                var producers = checkpoint.path("resultProducers");
                if (!producers.isArray() || producers.size() != 1) return;
                stage = producers.path(0).asInt(-1);
                if (stage < 0 || next.getAllocationsCount() != prior.getAllocationsCount() + 1
                        || next.getAllocations(prior.getAllocationsCount()).getStage() != stage) return;
            }
            default -> throw new IOException("Unknown isolated proposal type");
        }
        try (var watcher = directory.getFileSystem().newWatchService()) {
            directory.register(watcher, StandardWatchEventKinds.ENTRY_DELETE);
            if (!command.equals(Files.readString(armed))) throw new IOException("Original proposal command changed");
            var marker = Files.createTempFile(directory, "proposal-", ".pending");
            Files.writeString(marker, accepted.queryId() + " " + event + " " + fence + " " + stage);
            Files.move(marker, directory.resolve("paused-" + nonce), StandardCopyOption.ATOMIC_MOVE);
            // A successful experiment kills this process. Neither timeout nor cleanup permits a send.
            long expires = System.nanoTime() + TimeUnit.SECONDS.toNanos(150);
            while (Files.exists(armed)) {
                long remaining = expires - System.nanoTime();
                if (remaining <= 0) break;
                var observed = watcher.poll(remaining, TimeUnit.NANOSECONDS);
                if (observed == null) break;
                observed.pollEvents();
                if (!observed.reset()) break;
            }
            throw new IOException("Original proposal owner survived the fault boundary");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Original proposal was interrupted", interrupted);
        }
    }
}
