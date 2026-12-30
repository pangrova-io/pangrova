package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.BuiltInGenerationOutputFormats;
import org.pangrova.generation.codec.format.GenerationRevisionDigest;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Replay the existing generated overlay format, not a tabular export. One vector/locator pair describes each source. */
final class MetaGeneratedManifest {
    private MetaGeneratedManifest() {}

    static GenerationManifest prepare(GenerationJob job, List<GenerationPage> original,
            List<MetaTabularManifest.Completed> accepted, Instant at) {
        if (!GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(job.artifactType())
                || job.executionKind() != GenerationExecutionKind.BUILD || accepted.size() != job.expectedPages()
                || accepted.isEmpty() || original.size() != accepted.size()) throw invalid();
        var roles = BuiltInGenerationOutputFormats.require(job.formatId(), job.artifactType()).sourceMapRoles();
        var pages = original.stream().collect(Collectors.toMap(GenerationPage::pageId, Function.identity()));
        var seen = new HashSet<String>();
        var sources = new HashSet<String>();
        var objectIds = new HashSet<String>();
        var outputs = new ArrayList<GenerationOutput>();
        long rows = 0;
        long bytes = 0;
        for (var finished : accepted) {
            var lease = finished.lease();
            var receipt = finished.receipt();
            var page = pages.get(lease.pageId());
            if (page == null || page.kind() != GenerationPageKind.SOURCE_MAP || lease.kind() != page.kind()
                    || !seen.add(page.pageId()) || !job.tenantId().equals(lease.tenantId())
                    || !job.jobId().equals(lease.jobId()) || lease.stageId() != page.stageId()
                    || lease.partitionId() != page.partitionId() || lease.pageOrdinal() != page.pageOrdinal()
                    || !lease.splits().equals(page.splits()) || !lease.dependencyPageIds().equals(page.dependencyPageIds())
                    || lease.attemptId() >= page.maxAttempts() || at.isBefore(receipt.completedAt())) throw invalid();
            var pairs = new HashMap<String, Map<String, GenerationOutput>>();
            for (var split : page.splits()) {
                if (!sources.add(split.dataObjectId())) throw invalid();
                pairs.put(split.dataObjectId(), new HashMap<>());
            }
            for (var output : receipt.outputs()) {
                var pair = pairs.get(output.sourceObjectId());
                var role = roles.get(output.objectRole());
                if (pair == null || role == null || role.scope() != output.scope() || role.ordinal() != output.ordinal()
                        || pair.putIfAbsent(output.objectRole(), output) != null || !objectIds.add(output.objectId())) {
                    throw invalid();
                }
                outputs.add(output);
                bytes = Math.addExact(bytes, output.sizeBytes());
            }
            for (var pair : pairs.values()) {
                if (!pair.keySet().equals(roles.keySet())) throw invalid();
                long sourceRows = pair.get("GENERATED_VALUES").rowCount();
                if (sourceRows != pair.get("ROW_LOCATORS").rowCount()) throw invalid();
                rows = Math.addExact(rows, sourceRows);
            }
        }
        if (outputs.isEmpty()) throw invalid();
        var digest = Sha256Digests.sha256();
        for (String field : List.of(job.tenantId(), job.artifactId(), job.artifactType(), job.stagingGeneration(),
                job.sourceId(), job.sourceSnapshot(), job.executionKind().name(), job.dependencySet().sha256(),
                job.emptyPartitionPolicy().name(), job.formatId(), Integer.toString(job.formatMajor()),
                Integer.toString(job.formatMinor()), job.schemaSha256().toLowerCase(Locale.ROOT), job.writerBuildId())) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        for (var output : ordered(outputs)) {
            for (String field : List.of(output.sourceObjectId(), output.objectRole(), output.objectId(),
                    output.opaqueUri(), output.checksumSha256().toLowerCase(Locale.ROOT), Long.toString(output.sizeBytes()),
                    Long.toString(output.rowCount()), Integer.toString(output.ordinal()), output.scope().name(),
                    output.encryptionKeyRef())) Sha256Digests.updateUtf8Frame(digest, field);
        }
        GenerationRevisionDigest.updateManifest(digest, outputs);
        String sha = HexFormat.of().formatHex(digest.digest());
        return new GenerationManifest(job.tenantId(), job.jobId(), job.artifactId(), job.artifactType(),
                job.stagingGeneration(), job.sourceId(), job.sourceSnapshot(), job.executionKind(), job.dependencySet(),
                job.emptyPartitionPolicy(), job.formatId(), job.formatMajor(), job.formatMinor(), job.schemaSha256(),
                job.writerBuildId(), "metadata://artifact-generation/" + sha, sha, outputs.size(), rows, bytes, at);
    }

    static List<GenerationOutput> ordered(List<GenerationOutput> outputs) {
        return outputs.stream().sorted(Comparator.comparing(GenerationOutput::sourceObjectId)
                .thenComparingInt(GenerationOutput::ordinal).thenComparing(GenerationOutput::objectId)).toList();
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Generated publication differs from its original source pages and output pairs");
    }
}
