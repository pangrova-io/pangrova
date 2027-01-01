package org.pangrova.testing.integration.catalog;

import org.pangrova.generation.api.enums.MultipartPhase;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipart.Verification;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.persistence.generation.api.exception.GenerationStorageException;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Discard the selected Meta response. Reopen the original journal without repeating any command. */
final class MultipartCommitLoss {
    enum Outcome { NORMAL, COMMITTED, ROLLED_BACK }

    private final Outcome outcome;
    private final AtomicBoolean armed = new AtomicBoolean();
    private final AtomicInteger injected = new AtomicInteger();

    MultipartCommitLoss(Outcome outcome) {
        this.outcome = outcome;
    }

    int injections() {
        return injected.get();
    }

    boolean rollback() {
        return outcome == Outcome.ROLLED_BACK;
    }

    void arm() {
        if (outcome != Outcome.NORMAL && !armed.compareAndSet(false, true)) {
            throw new AssertionError("The preceding journal operation did not reach its transaction boundary");
        }
    }

    private boolean lose() {
        if (!armed.compareAndSet(true, false)) return false;
        injected.incrementAndGet();
        if (rollback()) {
            throw new GenerationStorageException("Upload acknowledgement lost before submission",
                    new java.io.IOException("Disconnected before request"));
        }
        return true;
    }

    GenerationMultipartJournal wrap(GenerationMultipartJournal journal) {
        if (outcome == Outcome.NORMAL) return journal;
        return new GenerationMultipartJournal() {
            @Override
            public State reserve(GenerationLease lease, Draft draft, Optional<String> target, Instant now) {
                return journal.reserve(lease, draft, target, now);
            }

            @Override
            public State load(GenerationLease lease, int ordinal, Instant now) {
                return journal.load(lease, ordinal, now);
            }

            @Override
            public State beginInitiation(GenerationLease lease, int n, Instant now) {
                return journal.beginInitiation(lease, n, now);
            }

            @Override
            public State recordUpload(GenerationLease lease, int n, String upload, Instant now) {
                if (!lose()) return journal.recordUpload(lease, n, upload, now);
                journal.recordUpload(lease, n, upload, now);
                var result = load(lease, n, now);
                if (!result.uploadId().orElseThrow().equals(upload)) throw new AssertionError(result);
                return result;
            }

            @Override
            public State beginPart(GenerationLease lease, int n, int part, Instant now) {
                return journal.beginPart(lease, n, part, now);
            }

            @Override
            public State recordPart(GenerationLease lease, int n, String upload, Part part, Instant now) {
                if (!lose()) return journal.recordPart(lease, n, upload, part, now);
                journal.recordPart(lease, n, upload, part, now);
                var result = load(lease, n, now);
                if (!result.uploadId().orElseThrow().equals(upload)
                        || !partsAfter(lease, n, part.number() - 1, now).get(0).equals(part)) {
                    throw new AssertionError(result);
                }
                return result;
            }

            @Override
            public List<Part> partsAfter(GenerationLease lease, int n, int after, Instant now) {
                return journal.partsAfter(lease, n, after, now);
            }

            @Override
            public State beginCompletion(GenerationLease lease, int n, Instant now) {
                return journal.beginCompletion(lease, n, now);
            }

            @Override
            public State recordCompletion(GenerationLease lease, int n, String upload, Completion value, Instant now) {
                if (!lose()) return journal.recordCompletion(lease, n, upload, value, now);
                journal.recordCompletion(lease, n, upload, value, now);
                var result = load(lease, n, now);
                if (!result.completion().orElseThrow().equals(value)) throw new AssertionError(result);
                return result;
            }

            @Override
            public State recordVerified(GenerationLease lease, int n, Verification value, Instant now) {
                if (!lose()) return journal.recordVerified(lease, n, value, now);
                journal.recordVerified(lease, n, value, now);
                var result = load(lease, n, now);
                if (!result.verification().orElseThrow().equals(value)) throw new AssertionError(result);
                return result;
            }

            @Override
            public State beginAbort(GenerationLease lease, int n, Instant now) {
                return journal.beginAbort(lease, n, now);
            }

            @Override
            public State recordAbort(GenerationLease lease, int n, String upload, Instant now) {
                if (!lose()) return journal.recordAbort(lease, n, upload, now);
                journal.recordAbort(lease, n, upload, now);
                var result = load(lease, n, now);
                if (result.phase() != MultipartPhase.ABORTED) throw new AssertionError(result);
                return result;
            }
        };
    }
}
