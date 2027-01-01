package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.common.crypto.Sha256Digests;

/**
 * Original Native graph construction without a store, ID allocator, queue, or publication writer.
 */
public final class NativeIndexSubmissionPlanner {
    private NativeIndexSubmissionPlanner() {}

    /** Check the deployment against every frozen output operator before scheduling or recovering a build. */
    public static void requireStoredOutput(
            GenerationDispatchSpec dispatch, DurableIndexBuildService.AdmittedIndexOutput admitted) {
        DurableIndexBuildSubmission.requireStoredOutput(dispatch,
                new DurableIndexBuildSubmission.VersionedOutput(
                        admitted.authority(), admitted.readBytes(), admitted.writeBytes()));
    }

    public record Prepared(
            GenerationJob job, GenerationDispatchSpec dispatch, List<GenerationPage> pages) {
        public Prepared {
            pages = List.copyOf(pages);
        }
    }

    public static Prepared prepare(
            IndexDescriptor d,
            QualifiedTableName table,
            ConnectorReadSelection selected,
            NativeSourceIdentity source,
            List<GenerationSplit> splits,
            String attempt,
            String principal,
            NativeIndexArtifactLayout layout,
            DurableIndexBuildService.VersionedIndexOutputAdmission writer,
            Instant at) {
        return prepare(d, table, selected, source, splits, attempt, principal, layout, writer, at, Optional.empty());
    }

    public static Prepared prepare(
            IndexDescriptor d, QualifiedTableName table, ConnectorReadSelection selected, NativeSourceIdentity source,
            List<GenerationSplit> splits, String attempt, String principal, NativeIndexArtifactLayout layout,
            DurableIndexBuildService.VersionedIndexOutputAdmission writer, Instant at,
            Optional<GeneratedAnnIndexInputResolver.Held> generated) {
        if (splits.isEmpty()
                || !Long.toString(selected.snapshotId().orElseThrow()).equals(d.buildSnapshotId())
                || !source.selectedIdentity().equals(
                        generated.isPresent() ? selected.generatedSourceIdentity() : selected.sourceIdentity())
                || !source.ownerIdentity()
                        .equals(selected.physicalOwner().orElseThrow().identity())) {
            throw new IllegalArgumentException(
                    "Native index requires a complete nonempty exact retained source");
        }
        String tenant = d.tenantId();
        var identity = NativeIndexArtifactLayout.attempt(tenant, d, attempt);
        var admitted = Objects.requireNonNull(writer.require(tenant, identity));
        var uri = layout.stagingUri(identity);
        if (!uri.equals(admitted.authority().getRootUri()))
            throw new IllegalArgumentException("Native output root differs from the original DDL");
        var plan = DurableIndexBuildService.prepareBuild(d, table, selected, generated.isPresent());
        var input = generated.map(held -> GeneratedAnnIndexInputResolver.qualify(tenant, table, d.buildSnapshotId(),
                d.columnNames().get(0), selected, source, Sha256Digests.sha256Hex(held.catalog().toByteArray()),
                plan.plan().capability(), held.publication(), held.manifest(), held.dispatch(), held.measurements()));
        if (generated.isPresent()) {
            splits = GeneratedAnnIndexInputResolver.bindCatalog(splits, generated.orElseThrow().catalog());
        }
        var p = d.properties();
        int attempts = DurableIndexBuildService.boundedInt(p, "max_attempts", 5, 1, 100);
        var pages =
                DurableIndexBuildService.buildPages(
                        identity.jobId(), splits, plan.artifactType(), attempts);
        var budget =
                new GenerationDispatchSpec.ResourceGrant(
                        DurableIndexBuildService.boundedLong(
                                p,
                                "max_memory_bytes",
                                DurableIndexBuildService.DEFAULT_MEMORY_BYTES,
                                64L << 20,
                                64L << 30),
                        DurableIndexBuildService.boundedInt(p, "max_threads", 1, 1, 16),
                        DurableIndexBuildService.boundedLong(
                                p,
                                "max_spill_bytes",
                                DurableIndexBuildService.DEFAULT_SPILL_BYTES,
                                64L << 20,
                                256L << 30),
                        DurableIndexBuildService.boundedLong(
                                p,
                                "task_timeout_millis",
                                DurableIndexBuildService.DEFAULT_TASK_TIMEOUT_MILLIS,
                                1000,
                                Duration.ofDays(1).toMillis()));
        var result =
                DurableIndexBuildSubmission.create(
                        new DurableIndexBuildSubmission.Definition(
                                tenant,
                                principal,
                                identity.jobId(),
                                d,
                                table,
                                source,
                                plan.plan(),
                                plan.artifactType(),
                                plan.properties(),
                                pages,
                                Integer.toString(d.generation()),
                                uri,
                                identity.idempotencyKey(d.buildSnapshotId()),
                                budget,
                                at),
                        new DurableIndexBuildSubmission.VersionedOutput(
                                admitted.authority(), admitted.readBytes(), admitted.writeBytes()), input.orElse(null));
        return new Prepared(result.job(), result.dispatch(), pages);
    }
}
