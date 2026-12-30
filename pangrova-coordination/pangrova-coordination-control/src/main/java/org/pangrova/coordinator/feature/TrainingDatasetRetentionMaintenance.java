package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaimCompletion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceReleaseClaim;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.persistence.generation.api.job.GenerationPageControl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;

/** Drains one bounded batch of due versions through the source and exact-object owners. */
public final class TrainingDatasetRetentionMaintenance {
    private static final Logger LOG = LoggerFactory.getLogger(TrainingDatasetRetentionMaintenance.class);
    private static final int VERSION_LIMIT = 32;
    private static final int PAGE_SIZE = 4;
    private static final int METADATA_RECLAIM_LIMIT = 16;
    // Let a new authorized reader resume a frozen intake before routine cleanup can take its lock.
    private static final Duration INTAKE_RECOVERY_WINDOW = Duration.ofMinutes(1);
    private static final long METADATA_RECLAIM_NANOS = Duration.ofMillis(250).toNanos();
    private static final long VERSION_RECLAIM_NANOS = Duration.ofMillis(250).toNanos();
    private static final long RETRY_BACKOFF_SECONDS = 900;
    private final TrainingDatasetLifecycleStore lifecycle;
    private final GenerationPageControl jobs;
    private final BiConsumer<Version, List<SourceReleaseClaim>> release;
    private final Function<Version, GenerationManifest> manifest;
    private final Reclaimer reclaimer;
    private final Clock clock;
    private final LongSupplier nanoTime;
    private final long metadataBudgetNanos;
    private final long versionBudgetNanos;
    private boolean preferIntake = true;
    // In-memory preference only; the original durable retry queue always owns admission.
    private Key resumeAt;

    @FunctionalInterface
    public interface Reclaimer {
        void reclaim(Version version, List<ArtifactReclaim> receipts, Consumer<ArtifactReclaimCompletion> acknowledged);
    }

    /** Uses the same durable lifecycle and authorized source and object owners as SQL retirement. */
    public TrainingDatasetRetentionMaintenance(TrainingDatasetLifecycleStore lifecycle, GenerationPageControl jobs,
            BiConsumer<Version, List<SourceReleaseClaim>> release, Function<Version, GenerationManifest> manifest,
            Reclaimer reclaimer, Clock clock) {
        this(lifecycle, jobs, release, manifest, reclaimer, clock, System::nanoTime,
                METADATA_RECLAIM_NANOS, VERSION_RECLAIM_NANOS);
    }

    TrainingDatasetRetentionMaintenance(TrainingDatasetLifecycleStore lifecycle, GenerationPageControl jobs,
            BiConsumer<Version, List<SourceReleaseClaim>> release, Function<Version, GenerationManifest> manifest,
            Reclaimer reclaimer, Clock clock, LongSupplier nanoTime,
            long metadataBudgetNanos, long versionBudgetNanos) {
        this.lifecycle = lifecycle;
        this.jobs = jobs;
        this.release = release;
        this.manifest = manifest;
        this.reclaimer = reclaimer;
        this.clock = clock;
        this.nanoTime = nanoTime;
        this.metadataBudgetNanos = metadataBudgetNanos;
        this.versionBudgetNanos = versionBudgetNanos;
    }

    /** Returns true when another bounded pass may immediately advance backlog. */
    public boolean poll() {
        var now = clock.instant();
        var due = lifecycle.retentionCandidates(VERSION_LIMIT, now);
        boolean more = due.size() == VERSION_LIMIT;
        more |= advancePhysicalManifests(now);
        long started = nanoTime.getAsLong();
        int first = resumeAt == null ? 0 : Math.max(0, due.indexOf(resumeAt));
        for (int visited = 0; visited < due.size(); visited++) {
            // Do not split an in-flight exact reclaim. Even when saving its retry
            // preference failed, the next pass visits the next already-due member.
            Key key = due.get((first + visited) % due.size());
            if (visited > 0 && nanoTime.getAsLong() - started >= versionBudgetNanos) {
                resumeAt = key;
                return true;
            }
            try {
                Version version = lifecycle.retire(key, now);
                version.export().ifPresent(export -> jobs.cancelJob(key.id().tenantId(), export.jobId(),
                        "Training Dataset retention elapsed", now));
                release.accept(version, lifecycle.claimSourceReleases(key, now));
                var current = lifecycle.find(key).orElseThrow();
                var publishedManifest = current.export()
                        .filter(export -> current.pinState() == TrainingDatasetPinState.RELEASED)
                        .map(export -> jobs.findJob(key.id().tenantId(), export.jobId()).orElseThrow())
                        .filter(job -> job.state() == GenerationJobState.PUBLISHED)
                        .map(job -> manifest.apply(current));
                var receipts = lifecycle.artifactReclaimCandidates(key, PAGE_SIZE, clock.instant(), publishedManifest);
                reclaimer.reclaim(current, receipts, receipt -> {
                    if (!lifecycle.recordArtifactReclaimed(key, receipt, clock.instant())) {
                        throw new IllegalStateException("Training Dataset reclaim lost its exact durable receipt");
                    }
                });
                var completed = lifecycle.finishRetirement(key, clock.instant());
                if (completed.state() != TrainingDatasetState.RETIRED) {
                    boolean fullPage = receipts.size() == PAGE_SIZE;
                    more |= fullPage;
                    lifecycle.deferRetention(key, clock.instant().plusSeconds(
                            fullPage ? 1 : RETRY_BACKOFF_SECONDS));
                }
            } catch (RuntimeException failure) {
                LOG.warn("event=training_dataset_retention_retry dataset={} version={} reason={}",
                        key.id().datasetName(), key.version(), failure.getMessage());
                try {
                    lifecycle.deferRetention(key, clock.instant().plusSeconds(RETRY_BACKOFF_SECONDS));
                } catch (RuntimeException deferred) {
                    // A lost retry update is not a source/object acknowledgement.
                    // Keep the genuine obligation and let other selected versions advance.
                    LOG.warn("event=training_dataset_retention_defer_retry dataset={} version={}",
                            key.id().datasetName(), key.version(), deferred);
                }
            }
        }
        resumeAt = null;
        return more;
    }

    /** Share one bounded pass fairly between private intakes and reader-drained published metadata. */
    private boolean advancePhysicalManifests(Instant now) {
        long start = nanoTime.getAsLong();
        boolean intakePending = true;
        boolean retiredPending = true;
        for (int step = 0; step < METADATA_RECLAIM_LIMIT; step++) {
            boolean intake = (preferIntake && intakePending) || !retiredPending;
            // Alternate actual selected lanes, not failed attempts at the same lane.
            preferIntake = !intake;
            try {
                if (intake) {
                    intakePending = lifecycle.reclaimExpiredPhysicalManifestIntakes(
                            1, now.minus(INTAKE_RECOVERY_WINDOW)) > 0;
                } else {
                    retiredPending = lifecycle.reclaimRetiredPhysicalManifests(1) > 0;
                }
            } catch (RuntimeException failure) {
                // Each store operation owns its transaction. An unavailable lane
                // waits for the normal next poll without starving the other lane.
                LOG.warn("event=training_dataset_physical_manifest_reclaim_retry lane={} reason={}",
                        intake ? "intake" : "retired", failure.getMessage());
                if (intake) intakePending = false;
                else retiredPending = false;
            }
            if (!intakePending && !retiredPending) return false;
            if (nanoTime.getAsLong() - start >= metadataBudgetNanos) break;
        }
        return intakePending || retiredPending;
    }
}
