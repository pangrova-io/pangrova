package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.coordinator.enums.NativeIndexReplacementKind;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy;
import java.time.Instant;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;

import java.util.Objects;
import java.util.Optional;

/** Exact immutable Native publication dependency evidence, not a query or pin admission. */
final class NativeIndexPublicationSource {
    private final GenerationJobStore jobs;

    NativeIndexPublicationSource(GenerationJobStore jobs) {
        this.jobs = Objects.requireNonNull(jobs, "jobs");
    }

    Optional<NativeSourceIdentity> sourceProof(IndexDescriptor descriptor, IndexGenerationManifest active) {
        if (active == null) return retiredSourceProof(descriptor);
        if (descriptor.generation() != active.generation()) return Optional.empty();
        return matchingPublication(descriptor, active).flatMap(NativeIndexPublicationSource::sourceIdentity);
    }

    /** Automatic/recovered submissions cannot inherit another table's source. */
    Optional<NativeIndexReplacementSource> requiredPreviousSource(IndexDescriptor descriptor,
            IndexMetadataStore indexes, boolean explicitDdl) {
        if (explicitDdl) return Optional.empty();
        var active = indexes.findActiveIndexGeneration(descriptor.indexId()).orElse(null);
        if (active == null) return requiredRetiredSource(descriptor, indexes);
        if ((long) descriptor.generation() != (long) active.generation() + 1
                || !active.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())) {
            throw new IllegalStateException("Native replacement predecessor observation changed");
        }
        var proof = matchingPublication(descriptor, active).flatMap(NativeIndexPublicationSource::sourceIdentity);
        return Optional.of(requireReplacementProof(proof,
                active.sourceSnapshot().equals(descriptor.buildSnapshotId())));
    }

    private Optional<NativeIndexReplacementSource> requiredRetiredSource(IndexDescriptor requested,
            IndexMetadataStore indexes) {
        if (requested.lastIndexedSnapshotId() == null) return Optional.empty();
        var previous = indexes.findIndex(requested.indexId()).orElse(null);
        if (previous == null || (long) requested.generation() != (long) previous.generation() + 1
                || !Objects.equals(previous.lastIndexedSnapshotId(), requested.lastIndexedSnapshotId())) {
            throw new IllegalStateException("Retired Native predecessor observation changed");
        }
        var proof = retiredSourceProof(previous);
        if (indexes.findActiveIndexGeneration(requested.indexId()).isPresent()
                || indexes.findIndex(requested.indexId()).filter(previous::equals).isEmpty()) {
            throw new IllegalStateException("Retired Native predecessor observation changed");
        }
        return Optional.of(requireReplacementProof(proof,
                requested.lastIndexedSnapshotId().equals(requested.buildSnapshotId())));
    }

    private static NativeIndexReplacementSource requireReplacementProof(
            Optional<NativeSourceIdentity> proof, boolean sameSnapshot) {
        var kind = sameSnapshot ? NativeIndexReplacementKind.SELECTED_SNAPSHOT
                : NativeIndexReplacementKind.PHYSICAL_OWNER;
        return new NativeIndexReplacementSource(kind, proof.orElseThrow(() -> new IllegalStateException(
                "Original Native publication has no physical owner proof; explicit rebuild required")));
    }

    private Optional<NativeSourceIdentity> retiredSourceProof(IndexDescriptor descriptor) {
        if (!isRetiredPredecessor(descriptor)) return Optional.empty();
        // The retired projection supplies no read/reuse authority. The immutable
        // original publication can prove an owner for a fresh independently pinned build.
        return matchingPublication(descriptor, descriptor.generation(), descriptor.lastIndexedSnapshotId())
                .flatMap(NativeIndexPublicationSource::sourceIdentity);
    }

    private static boolean isRetiredPredecessor(IndexDescriptor descriptor) {
        return descriptor.indexType().requiresNativeArtifact()
                && descriptor.state() == IndexState.STALE
                && "native_source_snapshot_changed".equals(descriptor.staleReason())
                && descriptor.lastIndexedSnapshotId() != null
                && !descriptor.lastIndexedSnapshotId().isBlank()
                && !SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(descriptor.lastIndexedSnapshotId())
                && descriptor.lastIndexedSnapshotId().equals(descriptor.buildSnapshotId());
    }

    private static Optional<NativeSourceIdentity> sourceIdentity(GenerationManifest publication) {
        return publication.dependencySet().nativeSourceIdentity(publication.sourceId(), publication.sourceSnapshot())
                .filter(proof -> !SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(publication.sourceSnapshot())
                        || proof.selectedIdentity().equals(proof.ownerIdentity()));
    }

    private static boolean matchesJob(GenerationManifest publication, GenerationJob job) {
        return job.state() == GenerationJobState.PUBLISHED
                && job.tenantId().equals(publication.tenantId()) && job.jobId().equals(publication.jobId())
                && job.artifactId().equals(publication.artifactId())
                && job.artifactType().equals(publication.artifactType())
                && job.stagingGeneration().equals(publication.generation())
                && job.sourceId().equals(publication.sourceId())
                && job.sourceSnapshot().equals(publication.sourceSnapshot())
                && job.executionKind() == publication.executionKind()
                && job.dependencySet().equals(publication.dependencySet())
                && job.emptyPartitionPolicy() == publication.emptyPartitionPolicy()
                && matchesJobFormat(publication, job);
    }

    private static boolean matchesJobFormat(GenerationManifest publication, GenerationJob job) {
        return job.formatId().equals(publication.formatId())
                && job.formatMajor() == publication.formatMajor() && job.formatMinor() == publication.formatMinor()
                && job.schemaSha256().equalsIgnoreCase(publication.schemaSha256())
                && job.writerBuildId().equals(publication.writerBuildId());
    }

    /** Fences a proven unqualified replacement without rewriting or releasing its old published owner. */
    void fenceUnqualifiedReplacement(IndexMetadataStore indexes, IndexDescriptor requested, String attempt) {
        var active = indexes.findActiveIndexGeneration(requested.indexId());
        var previous = indexes.findIndex(requested.indexId()).orElse(null);
        if (!isReplacementPredecessor(requested, previous, active)) return;
        String reason = IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED;
        if (!indexes.failNativeSubmissionAttempt(requested.indexId(), requested.generation(), attempt,
                requested.updatedAt(), Instant.now(), reason)) {
            return;
        }
        var current = indexes.findIndex(requested.indexId()).orElse(null);
        if (current == null || !current.equals(previous)
                || !indexes.findActiveIndexGeneration(requested.indexId()).equals(active)) {
            return;
        }
        indexes.updateIndexState(current.indexId(), IndexState.STALE.name(), Instant.now(), reason,
                current.updatedAt(), current.state().name(), current.generation());
    }

    private static boolean isReplacementPredecessor(IndexDescriptor requested, IndexDescriptor previous,
            Optional<IndexGenerationManifest> active) {
        if (previous == null || previous.state() == IndexState.DROPPED
                || (long) requested.generation() != (long) previous.generation() + 1
                || !Objects.equals(previous.lastIndexedSnapshotId(), requested.lastIndexedSnapshotId())) {
            return false;
        }
        return active.map(publication -> publication.generation() == previous.generation()
                        && publication.sourceSnapshot().equals(previous.lastIndexedSnapshotId()))
                .orElseGet(() -> isRetiredPredecessor(previous));
    }

    /**
     * Source-only proof from the canonical published job and manifest. A
     * damaged index projection may still permit a fresh build from the same
     * source. Coverage/pruning must separately verify every artifact field.
     */
    private Optional<GenerationManifest> matchingPublication(
            IndexDescriptor descriptor, IndexGenerationManifest active) {
        if (!descriptor.indexId().equals(active.indexId())
                || !active.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())
                || !active.sourceId().equals(sourceId(descriptor))
                || !active.artifactType().equals(artifactType(descriptor))) {
            return Optional.empty();
        }
        return matchingPublication(descriptor, active.generation(), active.sourceSnapshot());
    }

    private Optional<GenerationManifest> matchingPublication(
            IndexDescriptor descriptor, int generation, String snapshot) {
        if (!descriptor.indexType().requiresNativeArtifact()) return Optional.empty();
        return jobs.findPublishedGeneration(
                        descriptor.tenantId(), descriptor.indexId(), Integer.toString(generation), snapshot)
                .filter(publication -> matches(descriptor, generation, snapshot, publication))
                .flatMap(publication -> jobs.findJob(publication.tenantId(), publication.jobId())
                        .filter(job -> matchesJob(publication, job))
                        .map(job -> publication));
    }

    private static boolean matches(IndexDescriptor descriptor, int generation, String snapshot,
            GenerationManifest publication) {
        return publication.tenantId().equals(descriptor.tenantId())
                && publication.artifactId().equals(descriptor.indexId())
                && publication.generation().equals(Integer.toString(generation))
                && publication.executionKind() == GenerationExecutionKind.BUILD
                && publication.artifactType().equals(artifactType(descriptor))
                && publication.sourceId().equals(sourceId(descriptor))
                && publication.sourceSnapshot().equals(snapshot);
    }

    private static String sourceId(IndexDescriptor descriptor) {
        return String.join(".", descriptor.catalogName(), descriptor.schemaName(), descriptor.tableName());
    }

    private static String artifactType(IndexDescriptor descriptor) {
        return descriptor.indexType() == IndexType.VECTOR
                ? GenerationOutputTypeIds.VECTOR_INDEX : GenerationOutputTypeIds.TEXT_INDEX;
    }
}
