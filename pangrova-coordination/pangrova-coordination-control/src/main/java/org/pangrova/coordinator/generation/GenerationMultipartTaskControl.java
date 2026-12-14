package org.pangrova.coordinator.generation;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.MeasuredReadback;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipart.Verification;
import org.pangrova.generation.api.execution.GenerationMultipartControl;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedPartition;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Task-local control for an already prepared ordered output attempt. Provider
 * calls remain in Native; every journal crossing reuses the existing database
 * authority and original page instead of replaying a Worker-supplied lease.
 */
@Internal
public final class GenerationMultipartTaskControl implements GenerationMultipartControl {
    private final GenerationMultipartJournal journal;
    private final GenerationLease issued;
    private final Supplier<GenerationLease> activeLease;
    private final TabularOutputCohortContract cohort;
    private final Clock clock;

    /** The same prepared partition and confirmed lease renewals owned by ordinary dispatch. */
    public GenerationMultipartTaskControl(GenerationMultipartJournal journal, PreparedPartition prepared,
            Supplier<GenerationLease> activeLease, Clock clock) {
        this.journal = Objects.requireNonNull(journal);
        issued = Objects.requireNonNull(prepared).lease();
        this.activeLease = Objects.requireNonNull(activeLease);
        this.clock = Objects.requireNonNull(clock);
        var job = prepared.job();
        cohort = TabularOutputCohortContract.fromFrozenStage(
                prepared.authority().dispatchSpec().stageGraph().requireStage(issued.stageId()),
                job.artifactId(), job.stagingGeneration(), job.sourceId(), job.sourceSnapshot()).orElseThrow();
        cohort.requireJob(job);
    }

    @Override
    public State reserve(Draft draft, String preparedTarget) {
        return journal.reserve(lease(), draft, Optional.of(preparedTarget), now());
    }

    @Override
    public State load(int ordinal) {
        return journal.load(lease(), ordinal, now());
    }

    @Override
    public State beginInitiation(int ordinal) {
        return journal.beginInitiation(lease(), ordinal, now());
    }

    @Override
    public State recordUpload(int ordinal, String originalUploadId) {
        return journal.recordUpload(lease(), ordinal, originalUploadId, now());
    }

    @Override
    public State beginPart(int ordinal, int part) {
        return journal.beginPart(lease(), ordinal, part, now());
    }

    @Override
    public State recordPart(int ordinal, String uploadId, Part original) {
        return journal.recordPart(lease(), ordinal, uploadId, original, now());
    }

    @Override
    public List<Part> partsAfter(int ordinal, int afterPart) {
        return journal.partsAfter(lease(), ordinal, afterPart, now());
    }

    @Override
    public State beginCompletion(int ordinal) {
        return journal.beginCompletion(lease(), ordinal, now());
    }

    @Override
    public State recordCompletion(int ordinal, String uploadId, Completion original) {
        return journal.recordCompletion(lease(), ordinal, uploadId, original, now());
    }

    @Override
    public State recordVerified(int ordinal, MeasuredReadback observed) {
        Objects.requireNonNull(observed);
        var current = lease();
        var original = cohort.multipartRevision(observed.targetUri(), observed.versionId(), observed.sizeBytes());
        if (original.provider() != observed.provider()) {
            throw new IllegalArgumentException("Native readback differs from its original storage provider");
        }
        // The persistence transaction verifies exact target, original version,
        // actual digest and current existing lease again before recording.
        return journal.recordVerified(current, ordinal, new Verification(original, observed.observedSha256()), now());
    }

    @Override
    public State beginAbort(int ordinal) {
        return journal.beginAbort(lease(), ordinal, now());
    }

    @Override
    public State recordAbort(int ordinal, String uploadId) {
        return journal.recordAbort(lease(), ordinal, uploadId, now());
    }

    private Instant now() { return clock.instant(); }

    private GenerationLease lease() {
        var current = activeLease.get();
        if (current == null) throw new IllegalStateException("Original multipart task no longer active");
        if (!sameAttempt(current) || !sameCoordinates(current) || !sameInputs(current)
                || current.expiresAt().isBefore(issued.expiresAt())) {
            throw new IllegalStateException("Multipart control differs from its originally prepared task");
        }
        return current;
    }

    private boolean sameAttempt(GenerationLease current) {
        return current.attemptId() == issued.attemptId() && current.fencingToken() == issued.fencingToken()
                && current.ownerEpoch() == issued.ownerEpoch() && current.leaseOwner().equals(issued.leaseOwner())
                && GenerationExecutionOwner.from(current.executionAnchor())
                        .equals(GenerationExecutionOwner.from(issued.executionAnchor()));
    }

    private boolean sameCoordinates(GenerationLease current) {
        return current.tenantId().equals(issued.tenantId()) && current.jobId().equals(issued.jobId())
                && current.pageId().equals(issued.pageId()) && current.stageId() == issued.stageId()
                && current.partitionId() == issued.partitionId() && current.pageOrdinal() == issued.pageOrdinal()
                && current.kind() == issued.kind();
    }

    private boolean sameInputs(GenerationLease current) {
        return current.splits().equals(issued.splits())
                && current.dependencyPageIds().equals(issued.dependencyPageIds());
    }
}
