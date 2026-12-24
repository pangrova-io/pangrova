package org.pangrova.persistence.generation.api.job;

import org.pangrova.common.api.annotation.Internal;

import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.generation.api.page.GenerationSplit;

import org.pangrova.generation.api.publication.GenerationManifest;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Optional;

/** Durable, lease-fenced control plane for generic immutable artifact builds. */
@Internal
public interface GenerationJobStore {
    int GENERATED_ANN_SOURCE_WINDOW = 256;

    void createJob(
            GenerationJob job, GenerationDispatchSpec dispatchSpec,
            List<GenerationPage> pages);

    /** Records and reauthorizes a stable pin intent before any connector effect or source read. */
    SnapshotPinIntent reserveSnapshotPin(SnapshotPinReservation reservation);

    /** Atomically records that the exact connector pin is known to exist. */
    boolean markSnapshotPinPinned(String tenantId, String pinOwner, Instant now);

    /** Fences connector release against new execution references; retries remain idempotent. */
    boolean beginSnapshotPinRelease(String tenantId, String pinOwner, Instant now);

    /** Claims a maintenance release only if current durable eligibility still holds. */
    Optional<SnapshotPinIntent> claimSnapshotPinCleanup(
            String tenantId, String pinOwner, Instant orphanGraceCutoff, Instant droppedGraceCutoff, Instant now);

    /** Atomically records successful idempotent connector release. */
    boolean markSnapshotPinReleased(String tenantId, String pinOwner, Instant now);

    Optional<SnapshotPinIntent> findSnapshotPin(String tenantId, String pinOwner);

    /** Reauthorizes the exact persisted submission subject, without mutating or admitting its connector pin. */
    default Optional<SnapshotPinIntent> loadAuthorizedSnapshotPin(String tenantId, String pinOwner) {
        throw new UnsupportedOperationException("Durable pin submission authority is unavailable");
    }

    Optional<SnapshotPinIntent> findSnapshotPinForJob(String tenantId, String jobId);

    /** Creates the job and binds its exact PINNED ledger row in one transaction. */
    void createSnapshotPinnedJob(
            GenerationJob job, GenerationDispatchSpec dispatchSpec,
            List<GenerationPage> pages, String pinOwner);

    /** Reauthorizes the separately typed generated-value source owner bound to this durable job. */
    default Optional<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin>
            loadAuthorizedGeneratedValueSnapshotPin(String tenantId, String jobId) {
        throw new UnsupportedOperationException("Generated value source retention is unavailable");
    }

    /** Retains the exact published generated source for this original live read execution. */
    default void retainGeneratedValueSnapshotPinForExecution(String tenantId, String jobId, String artifactId,
            String generation, String sourceId, String sourceSnapshot, String catalogDeploymentSha256,
            org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity expected,
            String executionId) {
        throw new UnsupportedOperationException("Generated value read retention is unavailable");
    }

    /** Existing failed/cancelled generated job owner may be released only after every actual execution drains. */
    default List<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin>
            listGeneratedValueSnapshotPinCleanup(int limit, Instant cutoff, Instant now) {
        throw new UnsupportedOperationException("Generated value retention cleanup is unavailable");
    }

    /** Claims only the same durable eligible owner, never merely a previously listed candidate. */
    default Optional<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin>
            claimGeneratedValueSnapshotPinCleanup(String tenantId, String pinOwner, Instant cutoff, Instant now) {
        throw new UnsupportedOperationException("Generated value retention cleanup is unavailable");
    }

    /** Completes the existing RELEASING owner after actual connector release. */
    default boolean markGeneratedValueSnapshotPinReleased(String tenantId, String pinOwner, Instant now) {
        throw new UnsupportedOperationException("Generated value retention cleanup is unavailable");
    }

    /** Lists orphaned, terminal, or dropped-generation pins whose durable read references have drained. */
    List<SnapshotPinIntent> listSnapshotPinCleanupCandidates(
            int limit, Instant orphanGraceCutoff, Instant droppedGraceCutoff);

    /** Bounded read-only operational sample; unsupported stores report no observation. */
    default Optional<SnapshotPinPressure> observeSnapshotPinPressure(int maxPerState, Instant observedAt) {
        return Optional.empty();
    }

    /** Lists unbound submission intents eligible for bounded recovery. */
    List<SnapshotPinIntent> listUnboundSnapshotPinsForRecovery(int limit, Instant retryCutoff);

    /** Defers another recovery attempt while checking that this remains an unbound intent. */
    Optional<SnapshotPinIntent> claimSnapshotPinRecovery(
            String tenantId, String pinOwner, Instant retryCutoff, Instant now);

    /** Retains a published pin for one exact live execution that may hydrate source rows. */
    void retainSnapshotPinForExecution(
            String tenantId, String artifactId, String generation,
            String sourceSnapshot, String executionId);

    /** Selects and retains the exact two original owners for a bounded live generated ANN read. */
    default GeneratedAnnRead retainGeneratedAnnRead(GenerationManifest index,
            org.pangrova.execution.api.ownership.ExecutionAnchor query, String principal,
            java.util.Map<String, GeneratedAnnQuerySource> sources,
            GeneratedAnnModelCheck modelCheck) {
        throw new UnsupportedOperationException("Generated ANN query transaction is unavailable");
    }

    /** Wire-stable physical selection and independently bound catalog deployment of the current query. */
    record GeneratedAnnQuerySource(String splitId, String catalogDeploymentSha256) {
        public GeneratedAnnQuerySource {
            if (splitId == null || splitId.isBlank()) throw new IllegalArgumentException("Missing generated ANN split");
            org.pangrova.common.crypto.Sha256Digests.requireSha256(catalogDeploymentSha256,
                    "generated ANN query catalog deployment");
        }
    }

    /** Issued only after revalidating both publishers, exact page receipts and pins on one owned transaction. */
    record GeneratedAnnRead(GenerationManifest manifest, org.pangrova.execution.api.ownership.ExecutionAnchor anchor,
            Map<String, GeneratedAnnQuerySource> sources, List<GenerationOutput> outputs) {
        public GeneratedAnnRead {
            java.util.Objects.requireNonNull(manifest);
            java.util.Objects.requireNonNull(anchor);
            sources = Map.copyOf(sources);
            if (sources.isEmpty() || sources.size() > GENERATED_ANN_SOURCE_WINDOW) {
                throw new IllegalArgumentException("Generated ANN receipt exceeds its original source window");
            }
            outputs = List.copyOf(outputs);
        }

        public Set<String> sourceObjects() {
            return sources.keySet();
        }
    }

    /** Deployment verifier consumes facts read from the original publisher; it cannot invent a query identity. */
    @FunctionalInterface
    interface GeneratedAnnModelCheck {
        void require(GenerationManifest index, GenerationDispatchSpec indexDispatch,
                GenerationDispatchSpec inputDispatch, String catalogDeployment);
    }

    /** Immutable memory demand selected with the runnable job, before any attempt is claimed. */
    record RunnableJob(GenerationJobKey key, long maxMemoryBytes) {}

    /** Lists runnable jobs that fit the largest available Worker grant, in stable age order. */
    List<RunnableJob> listRunnableJobs(int limit, long availableMemoryBytes, Instant now);

    /**
     * Nonterminal pre-claim source deferral of one exact observed runnable job.
     * Move the queue order and delay only still-pending pages; never claim,
     * increment attempts, revoke a lease or release a source pin.
     */
    boolean deferUnqualifiedRunnableJob(
            GenerationJob observed, Instant nextAvailableAt, String reason, Instant now);

    /** Returns complete jobs with an available/expired publication lease in stable order. */
    List<GenerationJobKey> listReadyForPublication(int limit, Instant now);

    Optional<GenerationLease> claimNextPage(
            String tenantId, String jobId,
            org.pangrova.execution.api.ownership.ExecutionAnchor executionAnchor, long ownerEpoch,
            Duration leaseDuration, Instant now);

    /** Returns the original persisted expiry, or empty when the exact lease was not renewed. */
    Optional<Instant> renewPage(GenerationLease lease, Duration leaseDuration, Instant now);

    /** Commits one validated Native report and atomically advances the all-pages barrier. */
    boolean completePage(GenerationPageCompletion completion);

    boolean retryPage(
            GenerationLease lease, Instant nextAvailableAt,
            String failureReason, Instant now);

    boolean failPage(GenerationLease lease, String failureReason, Instant now);

    Optional<GenerationJob> findJob(String tenantId, String jobId);

    /** Finds one exact durable routing association, without granting execution authority. */
    Optional<GenerationJobKey> findExecutionJob(String executionId);

    Optional<GenerationDispatchSpec> findDispatchSpec(String tenantId, String jobId);

    /** Loads replayable work only after current subject, tenant, grants and observed policies are validated. */
    GenerationDispatchSpec loadAuthorizedDispatchSpec(String tenantId, String jobId);

    /** Looks up the exact immutable publication; unpublished work is never returned. */
    Optional<GenerationManifest> findPublishedGeneration(
            String tenantId, String artifactId, String generation, String sourceSnapshot);

    List<GenerationOutput> loadCompleteOutputs(String tenantId, String jobId);

    /**
     * Loads immutable intermediate objects from an exact set of succeeded
     * dependency pages. Artifact bytes remain in object storage.
     */
    List<GenerationOutput> loadDependencyOutputs(
            String tenantId, String jobId, List<String> dependencyPageIds);

    /**
     * Loads only immutable objects belonging to the requested source objects
     * of a published generation. Implementations must fail closed when the
     * generation is not published; query dispatch must never observe staging
     * output or scan an entire large manifest to bind one task partition.
     */
    List<GenerationOutput> loadPublishedOutputs(
            String tenantId, String jobId, java.util.Set<String> sourceObjectIds);

    /**
     * Compares exact canonical split bytes for durable stage dependencies.
     * Query scans may add predicates or projection detail and instead compare
     * immutable source ranges using {@link #loadPublishedSourceSplits}.
     */
    boolean matchesPublishedSplits(
            String tenantId, String jobId,
            java.util.Map<String, String> sourceSplitSha256);

    /** Loads checksummed build splits for immutable source-range comparison by the Coordinator. */
    java.util.Map<String, GenerationSplit> loadPublishedSourceSplits(
            String tenantId, String jobId, java.util.Set<String> sourceObjectIds);

    /** Claims the metadata-only publication lease for a job whose every page succeeded. */
    Optional<GenerationJob> claimReadyForPublication(
            String tenantId, String jobId,
            org.pangrova.execution.api.ownership.ExecutionAnchor executionAnchor, long ownerEpoch,
            Duration leaseDuration, Instant now);

    /**
     * Releases one exact publication claim into a bounded retry delay.
     * The publication fencing token prevents an obsolete publisher from
     * delaying a newer claim after failover.
     */
    boolean deferPublication(
            GenerationJob claim, String owner, long ownerEpoch,
            Instant nextAvailableAt, String failureReason, Instant now);

    boolean markPublished(
            String tenantId, String jobId, String owner, long ownerEpoch,
            long publicationFencingToken, Instant now);

    /** Cancels only while the exact publication claim and fencing token remain current. */
    boolean cancelPublicationClaim(
            GenerationJob claim, String owner, long ownerEpoch, String reason, Instant now);

    /** Reads only the current authorized subject's exact generated work for one table. */
    default List<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildStatus>
            listOwnedGeneratedValueBuilds(
                    org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target) {
        throw new UnsupportedOperationException("Generated value maintenance is unavailable");
    }

    /** Continues a caller-cancelled target with the same graph, source pin, fencing and attempt budget. */
    default int resumeOwnedGeneratedValueBuild(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String artifactId, Instant now) {
        throw new UnsupportedOperationException("Generated value maintenance is unavailable");
    }

    /** Cancels only the exact subject's nonterminal generated jobs after current authority is rechecked. */
    default int cancelOwnedGeneratedValueBuilds(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String artifactId, Instant now) {
        throw new UnsupportedOperationException("Generated value maintenance is unavailable");
    }

    /** Cancels every non-terminal generation for an artifact and fences its work pages. */
    int cancelArtifactBuilds(String tenantId, String artifactId, Instant now);

    /** Cancels exactly one uncompleted job after its subject or observed policy loses authority. */
    boolean cancelJob(String tenantId, String jobId, String reason, Instant now);
}
