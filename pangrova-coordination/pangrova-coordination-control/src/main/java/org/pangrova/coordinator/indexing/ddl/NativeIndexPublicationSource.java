package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.job.GenerationJob;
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

    Optional<String> selectedIdentity(IndexDescriptor descriptor, IndexGenerationManifest active) {
        if (descriptor.generation() != active.generation()) return Optional.empty();
        return matchingPublication(descriptor, active).flatMap(OriginalPublication::identity);
    }

    NativeSourceOwnerObservation retainedOwner(IndexDescriptor descriptor, IndexGenerationManifest active,
            ArtifactSnapshotPinValidator validator) {
        if (active == null) return observeRetiredOwner(descriptor, validator);
        if (descriptor.generation() != active.generation()) return NativeSourceOwnerObservation.unavailable();
        return observeOwner(matchingPublication(descriptor, active), validator);
    }

    /** Automatic/recovered submissions cannot inherit another table's source. */
    Optional<NativeIndexReplacementSource> requiredPreviousSource(IndexDescriptor descriptor,
            IndexMetadataStore indexes, ArtifactSnapshotPinValidator validator, boolean explicitDdl) {
        if (explicitDdl) return Optional.empty();
        var active = indexes.findActiveIndexGeneration(descriptor.indexId()).orElse(null);
        if (active == null) return requiredRetiredSource(descriptor, indexes, validator);
        if ((long) descriptor.generation() != (long) active.generation() + 1
                || !active.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())) {
            throw new IllegalStateException("Native replacement predecessor observation changed");
        }
        if (active.sourceSnapshot().equals(descriptor.buildSnapshotId())) {
            return Optional.of(new NativeIndexReplacementSource(NativeIndexReplacementSource.Kind.SELECTED_SNAPSHOT,
                    matchingPublication(descriptor, active).flatMap(OriginalPublication::identity)
                            .orElseThrow(() -> new IllegalStateException(
                                    "Native predecessor has no exact selected source; explicit rebuild required"))));
        }
        return Optional.of(requireOwnerReplacement(
                observeOwner(matchingPublication(descriptor, active), validator), false));
    }

    private Optional<NativeIndexReplacementSource> requiredRetiredSource(IndexDescriptor requested,
            IndexMetadataStore indexes, ArtifactSnapshotPinValidator validator) {
        if (requested.lastIndexedSnapshotId() == null) return Optional.empty();
        var previous = indexes.findIndex(requested.indexId()).orElse(null);
        if (previous == null || (long) requested.generation() != (long) previous.generation() + 1
                || !Objects.equals(previous.lastIndexedSnapshotId(), requested.lastIndexedSnapshotId())) {
            throw new IllegalStateException("Retired Native predecessor observation changed");
        }
        var owner = observeRetiredOwner(previous, validator);
        if (indexes.findActiveIndexGeneration(requested.indexId()).isPresent()
                || indexes.findIndex(requested.indexId()).filter(previous::equals).isEmpty()) {
            throw new IllegalStateException("Retired Native predecessor observation changed");
        }
        return Optional.of(requireOwnerReplacement(owner,
                requested.lastIndexedSnapshotId().equals(requested.buildSnapshotId())));
    }

    private static NativeIndexReplacementSource requireOwnerReplacement(NativeSourceOwnerObservation owner,
            boolean sameSnapshot) {
        if (owner.state() == NativeSourceOwnerObservation.State.CHANGED) {
            throw new GenerationSourceUnqualifiedException(
                    "Original Native publication source incarnation changed; explicit rebuild required");
        }
        var identity = sameSnapshot ? owner.selectedIdentity() : owner.identity();
        var kind = sameSnapshot ? NativeIndexReplacementSource.Kind.SELECTED_SNAPSHOT
                : NativeIndexReplacementSource.Kind.PHYSICAL_OWNER;
        return new NativeIndexReplacementSource(kind, identity.orElseThrow(() -> new IllegalStateException(
                "Original Native publication has no retained owner proof; explicit rebuild required")));
    }

    private NativeSourceOwnerObservation observeRetiredOwner(
            IndexDescriptor descriptor, ArtifactSnapshotPinValidator validator) {
        if (!isRetiredPredecessor(descriptor)) return NativeSourceOwnerObservation.unavailable();
        // The retired projection supplies no query or artifact admission. Its
        // predecessor is the exact canonical published job and retained pin.
        return observeOwner(matchingPublication(descriptor, descriptor.generation(),
                descriptor.lastIndexedSnapshotId()), validator);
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

    private static NativeSourceOwnerObservation observeOwner(
            Optional<OriginalPublication> original, ArtifactSnapshotPinValidator validator) {
        var publication = original.orElse(null);
        if (publication == null) return NativeSourceOwnerObservation.unavailable();
        var selected = publication.identity();
        if (selected.isEmpty()) return NativeSourceOwnerObservation.unavailable();
        if (SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(publication.manifest().sourceSnapshot())) {
            // A logical EMPTY source has no historical snapshot to select again.
            return NativeSourceOwnerObservation.qualified(selected.orElseThrow(), selected.orElseThrow());
        }
        return validator.retainedOwner(publication.job());
    }

    private record OriginalPublication(GenerationManifest manifest, GenerationJob job) {
        Optional<String> identity() {
            return manifest.dependencySet().selectedSourceIdentity(manifest.sourceId(), manifest.sourceSnapshot());
        }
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
    private Optional<OriginalPublication> matchingPublication(
            IndexDescriptor descriptor, IndexGenerationManifest active) {
        if (!descriptor.indexId().equals(active.indexId())
                || !active.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())
                || !active.sourceId().equals(sourceId(descriptor))
                || !active.artifactType().equals(artifactType(descriptor))) {
            return Optional.empty();
        }
        return matchingPublication(descriptor, active.generation(), active.sourceSnapshot());
    }

    private Optional<OriginalPublication> matchingPublication(
            IndexDescriptor descriptor, int generation, String snapshot) {
        if (!descriptor.indexType().requiresNativeArtifact()) return Optional.empty();
        return jobs.findPublishedGeneration(
                        descriptor.tenantId(), descriptor.indexId(), Integer.toString(generation), snapshot)
                .filter(publication -> matches(descriptor, generation, snapshot, publication))
                .flatMap(publication -> jobs.findJob(publication.tenantId(), publication.jobId())
                        .filter(job -> matchesJob(publication, job))
                        .map(job -> new OriginalPublication(publication, job)));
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
