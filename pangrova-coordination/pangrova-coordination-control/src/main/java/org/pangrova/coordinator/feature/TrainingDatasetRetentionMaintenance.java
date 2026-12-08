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
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

/** Drains one bounded batch of due versions through the source and exact-object owners. */
public final class TrainingDatasetRetentionMaintenance {
    private static final Logger LOG = LoggerFactory.getLogger(TrainingDatasetRetentionMaintenance.class);
    private static final int VERSION_LIMIT = 32;
    private static final int PAGE_SIZE = 4;
    private static final int INTAKE_RECLAIM_LIMIT = 16;
    private static final long INTAKE_RECLAIM_MILLIS = 250;
    private static final long INTAKE_RECLAIM_NANOS = java.time.Duration.ofMillis(INTAKE_RECLAIM_MILLIS).toNanos();
    private static final long RETRY_BACKOFF_SECONDS = 900;
    private final TrainingDatasetLifecycleStore lifecycle;
    private final GenerationJobStore jobs;
    private final BiConsumer<Version, List<SourceReleaseClaim>> release;
    private final Function<Version, GenerationManifest> manifest;
    private final Reclaimer reclaimer;
    private final Clock clock;
    private boolean preferIntake = true;

    @FunctionalInterface
    public interface Reclaimer {
        void reclaim(Version version, List<ArtifactReclaim> receipts, Consumer<ArtifactReclaimCompletion> acknowledged);
    }

    /** Uses the same durable lifecycle and authorized source and object owners as SQL retirement. */
    public TrainingDatasetRetentionMaintenance(TrainingDatasetLifecycleStore lifecycle, GenerationJobStore jobs,
            BiConsumer<Version, List<SourceReleaseClaim>> release, Function<Version, GenerationManifest> manifest,
            Reclaimer reclaimer, Clock clock) {
        this.lifecycle = lifecycle;
        this.jobs = jobs;
        this.release = release;
        this.manifest = manifest;
        this.reclaimer = reclaimer;
        this.clock = clock;
    }

    /** Returns true when another bounded pass may immediately advance backlog. */
    public boolean poll() {
        var now = clock.instant();
        var due = lifecycle.retentionCandidates(VERSION_LIMIT, now);
        boolean more = due.size() == VERSION_LIMIT;
        try {
            more |= advancePhysicalManifests(now);
        } catch (RuntimeException failure) {
            LOG.warn("event=training_dataset_physical_intake_reclaim_retry reason={}", failure.getMessage());
        }
        for (Key key : due) {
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
                lifecycle.deferRetention(key, clock.instant().plusSeconds(RETRY_BACKOFF_SECONDS));
            }
        }
        return more;
    }

    /** Share one bounded pass fairly between private intakes and reader-drained published metadata. */
    private boolean advancePhysicalManifests(java.time.Instant now) {
        long start = System.nanoTime();
        boolean intakePending = true;
        boolean retiredPending = true;
        for (int step = 0; step < INTAKE_RECLAIM_LIMIT; step++) {
            if ((preferIntake && intakePending) || !retiredPending) {
                intakePending = lifecycle.reclaimExpiredPhysicalManifestIntakes(1, now) > 0;
            } else {
                retiredPending = lifecycle.reclaimRetiredPhysicalManifests(1) > 0;
            }
            preferIntake = !preferIntake;
            if (!intakePending && !retiredPending) return false;
            if (System.nanoTime() - start >= INTAKE_RECLAIM_NANOS) break;
        }
        return intakePending || retiredPending;
    }
}
