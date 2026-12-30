package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Computes the manifest from the accepted reports of one export. The publication CAS belongs to MetaServer. */
final class MetaTabularManifest {
    private MetaTabularManifest() {}

    record Completed(GenerationLease lease, GenerationPageCompletion receipt) {
        Completed {
            var raw = receipt.reportBytes();
            if (!receipt.pageId().equals(lease.pageId()) || !receipt.tenantId().equals(lease.tenantId())
                    || !receipt.jobId().equals(lease.jobId()) || receipt.fencingToken() != lease.fencingToken()
                    || receipt.ownerEpoch() != lease.ownerEpoch()
                    || !receipt.executionOwner().equals(GenerationExecutionOwner.from(lease.executionAnchor()))
                    || !receipt.completedAt().isBefore(lease.expiresAt())
                    || receipt.completedAt().isBefore(lease.executionAnchor().acquiredAt())
                    || raw == null || raw.length == 0 || !Sha256Digests.sha256Hex(raw).equals(receipt.reportSha256())) {
                throw new IllegalArgumentException("Tabular receipt does not match its original page grant");
            }
        }
    }

    static GenerationManifest prepare(MetaGenerationJobs.Original original, List<Completed> accepted, Instant at) {
        var job = original.job();
        if (!GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())
                || job.executionKind() != GenerationExecutionKind.EXPORT || accepted.size() != job.expectedPages()
                || original.pages().size() != job.expectedPages()) {
            throw new IllegalArgumentException("Incomplete tabular generation");
        }
        var pages = original.pages().stream().collect(Collectors.toUnmodifiableMap(
                org.pangrova.generation.api.page.GenerationPage::pageId, Function.identity()));
        var seen = new HashSet<String>();
        var outputs = new ArrayList<GenerationOutput>();
        for (var finished : accepted) {
            var lease = finished.lease();
            var receipt = finished.receipt();
            var page = pages.get(lease.pageId());
            if (page == null || !seen.add(page.pageId()) || !job.tenantId().equals(lease.tenantId())
                    || !job.jobId().equals(lease.jobId()) || page.stageId() != lease.stageId()
                    || page.partitionId() != lease.partitionId() || page.pageOrdinal() != lease.pageOrdinal()
                    || page.kind() != lease.kind() || !page.splits().equals(lease.splits())
                    || !page.dependencyPageIds().equals(lease.dependencyPageIds())
                    || lease.attemptId() >= page.maxAttempts() || at.isBefore(receipt.completedAt())) {
                throw new IllegalArgumentException("Foreign or duplicated generation page");
            }
            boolean terminal = original.dispatch().stageGraph().requireStage(page.stageId()).publicationOutput();
            if (terminal == receipt.outputs().isEmpty() || receipt.outputs().stream()
                    .anyMatch(output -> !page.pageId().equals(output.sourceObjectId()))) {
                throw new IllegalArgumentException("Wrong terminal output coverage");
            }
            outputs.addAll(receipt.outputs());
        }
        if (outputs.isEmpty()) throw new IllegalArgumentException("Missing terminal schema object");
        var identity = new TabularExportManifestCodec.Identity(job.tenantId(), job.artifactId(), job.artifactType(),
                job.stagingGeneration(), job.sourceId(), job.sourceSnapshot(), job.executionKind(), job.dependencySet(),
                job.emptyPartitionPolicy(), job.formatId(), job.formatMajor(), job.formatMinor(), job.schemaSha256(),
                job.writerBuildId());
        var summary = TabularExportManifestCodec.summarize(identity, outputs);
        var manifest = new GenerationManifest(job.tenantId(), job.jobId(), job.artifactId(), job.artifactType(),
                job.stagingGeneration(), job.sourceId(), job.sourceSnapshot(), job.executionKind(), job.dependencySet(),
                job.emptyPartitionPolicy(), job.formatId(), job.formatMajor(), job.formatMinor(), job.schemaSha256(),
                job.writerBuildId(), summary.manifestUri(), summary.manifestSha256(), summary.objectCount(),
                summary.rowCount(), summary.totalBytes(), at);
        TabularExportManifestCodec.verifyAndOrder(manifest, outputs);
        return manifest;
    }
}
