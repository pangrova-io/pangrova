package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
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
        if (!descriptor.indexType().requiresNativeArtifact()
                || !descriptor.indexId().equals(active.indexId())
                || descriptor.generation() != active.generation()
                || !active.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())) {
            return Optional.empty();
        }
        return jobs.findPublishedGeneration(descriptor.tenantId(), active.indexId(),
                        Integer.toString(active.generation()), active.sourceSnapshot())
                .filter(publication -> matches(descriptor, active, publication))
                .flatMap(publication -> publication.dependencySet()
                        .selectedSourceIdentity(publication.sourceId(), publication.sourceSnapshot()));
    }

    private static boolean matches(IndexDescriptor descriptor, IndexGenerationManifest active,
            GenerationManifest publication) {
        String fqn = String.join(".", descriptor.catalogName(), descriptor.schemaName(), descriptor.tableName());
        return publication.tenantId().equals(descriptor.tenantId())
                && publication.artifactId().equals(active.indexId())
                && publication.generation().equals(Integer.toString(active.generation()))
                && publication.executionKind() == GenerationExecutionKind.BUILD
                && publication.artifactType().equals(active.artifactType())
                && publication.sourceId().equals(fqn) && active.sourceId().equals(fqn)
                && publication.sourceSnapshot().equals(active.sourceSnapshot())
                && matchesFormat(active, publication)
                && matchesAggregate(active, publication);
    }

    private static boolean matchesFormat(IndexGenerationManifest active, GenerationManifest publication) {
        return publication.formatId().equals(active.format().formatId())
                && publication.formatMajor() == active.format().majorVersion()
                && publication.formatMinor() == active.format().minorVersion()
                && publication.writerBuildId().equals(active.format().writerBuildId())
                && publication.schemaSha256().equalsIgnoreCase(active.format().schemaSha256());
    }

    private static boolean matchesAggregate(IndexGenerationManifest active, GenerationManifest publication) {
        return publication.manifestSha256().equalsIgnoreCase(active.manifestSha256())
                && publication.publishedAt().equals(active.publishedAt())
                && publication.objectCount() == active.objectCount()
                && publication.rowCount() == active.rowCount()
                && publication.totalBytes() == active.totalBytes();
    }
}
