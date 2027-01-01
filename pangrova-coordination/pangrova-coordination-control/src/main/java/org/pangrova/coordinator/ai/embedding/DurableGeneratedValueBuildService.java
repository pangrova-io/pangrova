package org.pangrova.coordinator.ai.embedding;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildDescriptor;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmission;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmissionStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** The complete generated control API when a deployment supplies its own typed job and cleanup authority. */
public final class DurableGeneratedValueBuildService extends GeneratedAppendCompiler {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(DurableGeneratedValueBuildService.class);
    private static final int MAX_CLEANUP_PINS = 100;
    private static final Duration TERMINAL_PIN_GRACE = Duration.ofHours(1);
    private final GenerationJobStore store;

    public DurableGeneratedValueBuildService(GenerationJobStore store, GeneratedValueBuildSubmissionStore submissions,
            SnapshotGenerationSplitPlanner splitPlanner, WorkerSelector workerSelector, String baseArtifactUri,
            CatalogRegistry catalogs, ExecutionTraceContextFactory traceContexts) {
        super(authority(submissions), splitPlanner, workerSelector, baseArtifactUri, catalogs, traceContexts);
        this.store = Objects.requireNonNull(store);
    }

    private static Authority authority(GeneratedValueBuildSubmissionStore submissions) {
        Objects.requireNonNull(submissions);
        return new Authority() {
            @Override public void hold(WriteCommitEntry write, GeneratedColumnSet definitions, GeneratedValueBuildDescriptor descriptor,
                    GeneratedValueSnapshotPin.Reservation pin, Runnable acquire, Runnable validate) {
                var stored = submissions.reserveSnapshotPin(write, pin);
                if (stored.state() == SnapshotPinState.INTENDED) {
                    acquire.run();
                    submissions.markSnapshotPinPinned(write, pin, Instant.now());
                } else {
                    validate.run();
                }
            }

            @Override public void submit(WriteCommitEntry write, GeneratedColumnSet definitions, ConnectorSession session,
                    List<GeneratedValueBuildSubmission> builds) {
                submissions.submitCommittedBuilds(write, builds);
            }
        };
    }

    /** Reads only the exact authenticated subject's already-existing generated jobs. */
    List<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildStatus> ownedBuildStatus(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target) {
        return store.listOwnedGeneratedValueBuilds(target);
    }

    int resumeOwnedBuild(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String column, Instant now) {
        var table = new QualifiedTableName(target.catalogName(), target.schemaName(), target.tableName());
        return store.resumeOwnedGeneratedValueBuild(target, artifactId(sourceId(table), column), now);
    }

    /** Uses the original generated artifact identity; never starts or synthesizes a job. */
    int cancelOwnedBuilds(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String column, Instant now) {
        var table = new QualifiedTableName(target.catalogName(), target.schemaName(), target.tableName());
        return store.cancelOwnedGeneratedValueBuilds(target, artifactId(sourceId(table), column), now);
    }

    /** Cancels all unfinished generations of one generated target. */
    public int cancel(
            QualifiedTableName table, String targetColumn, UserIdentity user, Instant now) {
        return store.cancelArtifactBuilds(
                tenantId(user),
                artifactId(sourceId(table), targetColumn),
                Objects.requireNonNull(now, "now must not be null"));
    }

    /** Existing leader maintenance owns only failed/cancelled and actually drained sources. */
    public void cleanupDrainedSnapshotPins(java.util.function.BooleanSupplier stillLeader) {
        Objects.requireNonNull(stillLeader);
        Instant now = Instant.now();
        Instant cutoff = now.minus(TERMINAL_PIN_GRACE);
        for (var observed : store.listGeneratedValueSnapshotPinCleanup(MAX_CLEANUP_PINS, cutoff, now)) {
            if (!stillLeader.getAsBoolean()) return;
            var original = observed.reservation();
            try {
                var claim = store.claimGeneratedValueSnapshotPinCleanup(original.tenantId(),
                        original.pinOwner(), cutoff, Instant.now());
                if (claim.isEmpty()) continue;
                // The durable RELEASING claim blocks future references; a claimed connector
                // effect is allowed to drain even if the maintenance term stops.
                GeneratedValueRetainedSource.release(claim.orElseThrow().reservation(), catalogs);
                if (!store.markGeneratedValueSnapshotPinReleased(original.tenantId(),
                        original.pinOwner(), Instant.now())) {
                    throw new IllegalStateException("Generated retained release lost its original claim");
                }
            } catch (RuntimeException failure) {
                LOG.warn("event=generated_snapshot_pin_release_deferred owner={} error={}",
                        original.pinOwner(), failure.getMessage());
            }
        }
    }

}
