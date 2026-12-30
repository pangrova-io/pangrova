package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.BuiltInGenerationOutputFormats;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;
import org.pangrova.indexing.api.codec.NativeIndexManifestDigest;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Replays the frozen Native index output contract, never a tabular export or generated-value pair.
 */
final class MetaNativeIndexReceipts {
    private MetaNativeIndexReceipts() {}

    static GenerationManifest prepare(
            MetaGenerationJobs.Original original,
            List<MetaTabularManifest.Completed> completed,
            Instant at) {
        var job = original.job();
        if (job.executionKind() != GenerationExecutionKind.BUILD
                || !GenerationArtifactReportEvidence.requiresVersionedIndexOutput(
                        job.artifactType())
                || completed.isEmpty()
                || job.expectedPages() != completed.size()
                || original.pages().size() != completed.size()) throw invalid();
        if ("TEXT_INDEX".equals(job.artifactType())) return MetaTextIndexReceipts.prepare(original,completed,at);
        var format = BuiltInGenerationOutputFormats.require(job.formatId(), job.artifactType());
        // Current engine's recovered cohort contains source-map ranks only. A shard is never
        // the global/final corpus object. Do not promote partial BM25 or multi-stage outputs.
        if (format.requiresGenerationFinalize()
                || !format.dependencyReduceRoles().isEmpty()
                || format.sourceMapRoles().isEmpty()
                || format.sourceMapRoles().values().stream()
                        .anyMatch(r -> r.scope() != GenerationOutputScope.SOURCE_OBJECT))
            throw invalid();
        var pages =
                original.pages().stream()
                        .collect(Collectors.toMap(GenerationPage::pageId, Function.identity()));
        var seenPages = new HashSet<String>();
        var sources = new HashSet<String>();
        var objects = new HashSet<String>();
        var locations = new HashSet<String>();
        var output = new ArrayList<GenerationOutput>();
        long bytes = 0, rows = 0;
        for (var part : completed) {
            var lease = part.lease();
            var receipt = part.receipt();
            var page = pages.get(lease.pageId());
            if (page == null
                    || !seenPages.add(page.pageId())
                    || page.kind() != GenerationPageKind.SOURCE_MAP
                    || lease.kind() != page.kind()
                    || !lease.tenantId().equals(job.tenantId())
                    || !lease.jobId().equals(job.jobId())
                    || lease.stageId() != page.stageId()
                    || lease.partitionId() != page.partitionId()
                    || lease.pageOrdinal() != page.pageOrdinal()
                    || lease.attemptId() >= page.maxAttempts()
                    || !lease.splits().equals(page.splits())
                    || !lease.dependencyPageIds().equals(page.dependencyPageIds())
                    || at.isBefore(receipt.completedAt())) throw invalid();
            var bundles = new HashMap<String, HashMap<String, GenerationOutput>>();
            for (var split : page.splits()) {
                if (!sources.add(split.dataObjectId())) throw invalid();
                bundles.put(split.dataObjectId(), new HashMap<>());
            }
            for (var item : receipt.outputs()) {
                var role = format.sourceMapRoles().get(item.objectRole());
                var bundle = bundles.get(item.sourceObjectId());
                if (role == null
                        || bundle == null
                        || role.scope() != item.scope()
                        || role.ordinal() != item.ordinal()
                        || bundle.putIfAbsent(item.objectRole(), item) != null
                        || !objects.add(item.objectId())
                        || !locations.add(item.opaqueUri())) throw invalid();
                bytes = Math.addExact(bytes, item.sizeBytes());
                output.add(item);
            }
            for (var bundle : bundles.values()) {
                if (!bundle.keySet().equals(format.sourceMapRoles().keySet())
                        || !bundle.containsKey("ROW_LOCATORS")) throw invalid();
                long count = bundle.get("ROW_LOCATORS").rowCount();
                if (bundle.values().stream().anyMatch(v -> v.rowCount() != count)) throw invalid();
                rows = Math.addExact(rows, count);
            }
        }
        if (output.isEmpty() || !seenPages.equals(pages.keySet())) throw invalid();
        return manifest(job,output,rows,bytes,at);
    }

    static GenerationManifest manifest(org.pangrova.generation.api.job.GenerationJob job,List<GenerationOutput> output,long rows,long bytes,Instant at){
        var identity =
                new NativeIndexManifestDigest.Identity(
                        job.tenantId(),
                        job.artifactId(),
                        job.artifactType(),
                        job.stagingGeneration(),
                        job.sourceId(),
                        job.sourceSnapshot(),
                        job.executionKind().name(),
                        job.dependencySet().sha256(),
                        job.emptyPartitionPolicy().name(),
                        job.formatId(),
                        job.formatMajor(),
                        job.formatMinor(),
                        job.schemaSha256().toLowerCase(Locale.ROOT),
                        job.writerBuildId());
        var members =
                output.stream()
                        .map(
                                v ->
                                        new NativeIndexManifestDigest.Member(
                                                v.objectId(),
                                                v.opaqueUri(),
                                                v.objectRole(),
                                                v.sourceObjectId(),
                                                v.ordinal(),
                                                v.scope().name(),
                                                v.sizeBytes(),
                                                v.rowCount(),
                                                v.checksumSha256(),
                                                v.encryptionKeyRef(),
                                                v.s3VersionId(),
                                                v.exactRevision()))
                        .toList();
        var sha = NativeIndexManifestDigest.compute(identity, members);
        return new GenerationManifest(
                job.tenantId(),
                job.jobId(),
                job.artifactId(),
                job.artifactType(),
                job.stagingGeneration(),
                job.sourceId(),
                job.sourceSnapshot(),
                job.executionKind(),
                job.dependencySet(),
                job.emptyPartitionPolicy(),
                job.formatId(),
                job.formatMajor(),
                job.formatMinor(),
                job.schemaSha256(),
                job.writerBuildId(),
                "metadata://artifact-generation/" + sha,
                sha,
                members.size(),
                rows,
                bytes,
                at);
    }

    static List<GenerationOutput> ordered(List<GenerationOutput> outputs) {
        return outputs.stream()
                .sorted(
                        Comparator.comparing(GenerationOutput::sourceObjectId)
                                .thenComparingInt(GenerationOutput::ordinal)
                                .thenComparing(GenerationOutput::objectId))
                .toList();
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Incomplete frozen Native index generation");
    }
}
