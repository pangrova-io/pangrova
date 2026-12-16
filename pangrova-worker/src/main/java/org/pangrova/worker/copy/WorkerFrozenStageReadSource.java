package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadCommand;
import org.pangrova.protocol.stage.FrozenStageReadSourceExchange;
import org.pangrova.worker.transport.CompactionStageChannel;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

/** Worker-side binding of an admitted frozen read to the independently authenticated Coordinator. */
@Internal
public final class WorkerFrozenStageReadSource implements WorkerFrozenStageReadOwner.OriginalResolver {
    private final CompactionStageChannel control;
    private final Predicate<X509Certificate> trustedCoordinator;

    /** The deployment supplies its Coordinator identity check; cluster token possession is not enough. */
    public WorkerFrozenStageReadSource(CompactionStageChannel control, Predicate<X509Certificate> trustedCoordinator) {
        this.control = Objects.requireNonNull(control);
        this.trustedCoordinator = Objects.requireNonNull(trustedCoordinator);
    }

    @Override
    public WorkerFrozenStageReadOwner.Issued requireOriginal(X509Certificate caller, FrozenStageReadCommand command)
            throws IOException {
        if (caller == null || !trustedCoordinator.test(caller)) {
            throw new IOException("Frozen FILE read requires the installed Coordinator identity");
        }
        var original = control.openFrozenStageRead(command).reopen(command);
        return new WorkerFrozenStageReadOwner.Issued() {
            @Override public FrozenStageReadCommand command() { return command; }
            @Override public FrozenStageReadAssignment assignment() { return original; }
            @Override public WorkerFrozenStageReadOwner.Claim claim() {
                control.claimFrozenStageRead(command);
                return new ClaimedRead(command, original);
            }
            @Override public void recordJoined(long verifiedBytes) {
                var observed = new FrozenStageReadCommand.Observation(command.issuanceEventId(),
                        command.admissionSha256(), verifiedBytes);
                observed.require(command, original.maxReadBytes());
                control.recordFrozenStageReadJoined(observed);
            }
            @Override public void recordStoppedBeforeStorage() {
                control.recordFrozenStageReadStopped(new FrozenStageReadSourceExchange.StoppedBeforeStorage(command));
            }
            @Override public void recordStoppedAfterStorageJoined() {
                control.recordFrozenStageReadDrained(
                        new FrozenStageReadSourceExchange.StoppedAfterStorageJoined(command));
            }
        };
    }

    private final class ClaimedRead implements WorkerFrozenStageReadOwner.Claim {
        private final FrozenStageReadCommand command;
        private final FrozenStageReadAssignment original;
        private List<FrozenStageFile> roster;
        private Map<String, FrozenStageFile> members;
        private boolean closed;

        ClaimedRead(FrozenStageReadCommand command, FrozenStageReadAssignment original) {
            this.command = command;
            this.original = original;
        }

        @Override public FrozenStageReadAssignment currentAssignment() {
            if (closed) throw new IllegalStateException("Frozen FILE read claim is closed");
            control.requireLiveFrozenStageRead(command);
            return original;
        }

        @Override public List<FrozenStageFile> currentRoster() {
            currentAssignment();
            if (roster == null) {
                var selected = new LinkedHashMap<String, FrozenStageFile>();
                int pageSize = FrozenStageReadSourceExchange.PAGE_SIZE;
                int total = original.expectedFiles();
                for (int offset = 0; offset < total; offset += pageSize) {
                    var page = control.readFrozenStagePage(new FrozenStageReadSourceExchange.PageRequest(command,
                            offset));
                    page.require(command.issuanceEventId(), command.admissionSha256(), offset, total, pageSize,
                            original.importId(), original.manifestSha256(), original.rowManifestSha256());
                    for (var file : page.files()) {
                        if (selected.putIfAbsent(file.sourceSha256(), file) != null) {
                            throw new IllegalStateException("Duplicate source in the claimed FILE roster");
                        }
                    }
                }
                currentAssignment();
                roster = List.copyOf(selected.values());
                members = Map.copyOf(selected);
            }
            return roster;
        }

        @Override public FrozenStageFile currentFile(FrozenStageFile expected) {
            currentRoster();
            var chosen = members.get(expected.sourceSha256());
            if (!expected.equals(chosen)) throw new IllegalStateException("Claimed FILE member has changed");
            return chosen;
        }

        @Override public void close() {
            closed = true;
            members = null;
            roster = null;
        }
    }
}
