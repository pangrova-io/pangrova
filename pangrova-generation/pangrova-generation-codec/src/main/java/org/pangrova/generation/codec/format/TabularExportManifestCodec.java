package org.pangrova.generation.codec.format;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Canonical Arrow-export metadata digest, counters and immutable row ranges.
 * The v1 publication digest intentionally preserves its historical UTF-16 sort;
 * changing that ordering would invalidate previously published manifests.
 */
@Internal
public final class TabularExportManifestCodec {
    private static final String MANIFEST_PREFIX = "metadata://artifact-generation/";
    private static final Comparator<GenerationOutput> ORDER = Comparator
            .comparing(GenerationOutput::sourceObjectId)
            .thenComparingInt(GenerationOutput::ordinal)
            .thenComparing(GenerationOutput::objectId);

    private TabularExportManifestCodec() {}

    /** Inputs already bound by the fenced publication authority. */
    public record Identity(
            String tenantId, String artifactId, String artifactType,
            String generation, String sourceId, String sourceSnapshot,
            GenerationExecutionKind executionKind, GenerationDependencySet dependencySet,
            GenerationEmptyPartitionPolicy emptyPartitionPolicy, String formatId,
            int formatMajor, int formatMinor, String schemaSha256, String writerBuildId) {

        static Identity of(GenerationManifest manifest) {
            return new Identity(manifest.tenantId(), manifest.artifactId(), manifest.artifactType(),
                    manifest.generation(), manifest.sourceId(), manifest.sourceSnapshot(),
                    manifest.executionKind(), manifest.dependencySet(), manifest.emptyPartitionPolicy(),
                    manifest.formatId(), manifest.formatMajor(), manifest.formatMinor(),
                    manifest.schemaSha256(), manifest.writerBuildId());
        }
    }

    public record Summary(long objectCount, long rowCount, long totalBytes, String manifestSha256) {
        public String manifestUri() {
            return MANIFEST_PREFIX + manifestSha256;
        }
    }

    /** Sums physical chunk rows and binds the exact ordinal order, preserving historical singleton digests. */
    public static Summary summarize(Identity identity, List<GenerationOutput> outputs) {
        long bytes = outputs.stream().mapToLong(GenerationOutput::sizeBytes).reduce(0L, Math::addExact);
        // Each independently decodable chunk contributes its own rows. Legacy
        // singleton work units produce the exact same historical counters.
        long rows = outputs.stream().filter(output -> output.scope() == GenerationOutputScope.WORK_UNIT)
                .mapToLong(GenerationOutput::rowCount).reduce(0L, Math::addExact);
        return new Summary(outputs.size(), rows, bytes, digest(identity, outputs));
    }

    /**
     * Validates published metadata against the canonical manifest identity before deriving ranges.
     * This does not verify payload bytes; readers must independently verify each selected object's checksum.
     */
    public static List<GenerationOutput> verifyAndOrder(GenerationManifest manifest, List<GenerationOutput> outputs) {
        requireReadableFormat(manifest);
        if (TabularOutputCohortContract.isTrainingArtifact(manifest.artifactId())
                && (manifest.objectCount() > TabularOutputCohortContract.MAX_MANIFEST_OBJECTS
                       || outputs.size() > TabularOutputCohortContract.MAX_MANIFEST_OBJECTS)) {
            throw new IllegalStateException("Training Dataset exceeds its bounded manifest object cohort");
        }
        List<GenerationOutput> ordered = outputs.stream().sorted(ORDER).toList();
        requireExactWorkUnitOutputs(ordered);
        Summary actual = summarize(Identity.of(manifest), ordered);
        if (actual.objectCount() != manifest.objectCount()
                || actual.rowCount() != manifest.rowCount()
                || actual.totalBytes() != manifest.totalBytes()
                || !actual.manifestSha256().equalsIgnoreCase(manifest.manifestSha256())
                || !actual.manifestUri().equals(manifest.manifestUri())) {
            throw new IllegalStateException("Tabular export manifest differs from published metadata");
        }
        return ordered;
    }

    /** Maps a global physical half-open row interval onto immutable, ordered export objects. */
    public static List<ObjectRange> planRange(
            GenerationManifest manifest, List<GenerationOutput> outputs, long start, long stop) {
        List<GenerationOutput> ordered = verifyAndOrder(manifest, outputs);
        if (start < 0 || start > stop || stop > manifest.rowCount()) {
            throw new IllegalArgumentException("Tabular export range is outside the manifest");
        }
        List<ObjectRange> result = new ArrayList<>();
        long position = 0;
        for (GenerationOutput output : ordered) {
            long end = Math.addExact(position, output.rowCount());
            long from = Math.max(position, start);
            long to = Math.min(end, stop);
            if (from < to) {
                result.add(new ObjectRange(output, from - position, to - position));
            }
            position = end;
        }
        return List.copyOf(result);
    }

    /** One maximal contiguous range under full immutable-object verification budgets. */
    public record Page(long stop, long fullObjectBytes, int objectCount) {}

    /**
     * Plans a bounded page without opening or acknowledging any read. Full object bytes,
     * not only selected rows, are charged because the Worker verifies all selected bytes.
     */
    public static Page planPage(GenerationManifest manifest, List<GenerationOutput> outputs,
            long start, long stop, long maxBytes, int maxObjects) {
        List<GenerationOutput> ordered = verifyAndOrder(manifest, outputs);
        if (start < 0 || start > stop || stop > manifest.rowCount() || maxBytes <= 0 || maxObjects <= 0) {
            throw new IllegalArgumentException("Training Dataset page bounds or budget are invalid");
        }
        if (start == stop) {
            return schemaPage(ordered, stop, maxBytes);
        }
        return nonemptyPage(ordered, start, stop, maxBytes, maxObjects);
    }

    private static Page schemaPage(List<GenerationOutput> ordered, long stop, long maxBytes) {
        // Empty ranges still require a schema-bearing object when the reader supports an empty stream.
        if (ordered.isEmpty() || ordered.get(0).sizeBytes() > maxBytes) {
            throw new IllegalArgumentException("Training Dataset schema object exceeds its page budget");
        }
        return new Page(stop, ordered.get(0).sizeBytes(), 1);
    }

    private static Page nonemptyPage(List<GenerationOutput> ordered, long start, long stop,
            long maxBytes, int maxObjects) {
        long position = 0;
        long pageStop = start;
        long bytes = 0;
        int count = 0;
        for (var object : ordered) {
            long end = Math.addExact(position, object.rowCount());
            if (position < stop && end > start && end > position) {
                if (count == maxObjects || object.sizeBytes() > maxBytes - bytes) {
                    break;
                }
                bytes = Math.addExact(bytes, object.sizeBytes());
                count++;
                pageStop = Math.min(stop, end);
                if (pageStop == stop) {
                    break;
                }
            }
            position = end;
        }
        if (pageStop <= start || count == 0) {
            throw new IllegalArgumentException("Training Dataset first range object exceeds its page budget");
        }
        return new Page(pageStop, bytes, count);
    }

    /** Local half-open row interval within one verified output descriptor. */
    public record ObjectRange(GenerationOutput output, long start, long stop) {
        public ObjectRange {
            if (output == null || start < 0 || start >= stop || stop > output.rowCount()) {
                throw new IllegalArgumentException("Invalid tabular export object range");
            }
        }
    }

    private static void requireReadableFormat(GenerationManifest manifest) {
        if (!GenerationOutputTypeIds.TABULAR_EXPORT.equals(manifest.artifactType())
                || manifest.executionKind() != GenerationExecutionKind.EXPORT
                || !BuiltInCapabilityIdentifiers.TABULAR_EXPORT_FORMAT_ID.equals(manifest.formatId())
                || manifest.formatMajor() != BuiltInCapabilityIdentifiers.TABULAR_EXPORT_FORMAT_MAJOR
                || manifest.formatMinor() != 0) {
            throw new IllegalStateException("Unsupported tabular export manifest format");
        }
    }

    private static void requireExactWorkUnitOutputs(List<GenerationOutput> ordered) {
        Set<String> ids = new HashSet<>();
        Set<String> locations = new HashSet<>();
        int first = 0;
        while (first < ordered.size()) {
            String workUnit = ordered.get(first).sourceObjectId();
            int stop = first + 1;
            while (stop < ordered.size() && ordered.get(stop).sourceObjectId().equals(workUnit)) {
                stop++;
            }
            int count = stop - first;
            if (count > TabularOutputCohortContract.MAX_CHUNKS_PER_PAGE) {
                throw new IllegalStateException("Tabular export work unit exceeds its ordered chunk bound");
            }
            for (int i = first; i < stop; i++) {
                var output = ordered.get(i);
                requireExactObject(output, i - first, count, ids, locations);
            }
            first = stop;
        }
    }

    private static void requireExactObject(GenerationOutput output, int ordinal, int count,
            Set<String> ids, Set<String> locations) {
        if (!output.objectRole().equals("TABULAR_DATA") || output.scope() != GenerationOutputScope.WORK_UNIT
                || output.ordinal() != ordinal || !output.encryptionKeyRef().isEmpty()
                || !ids.add(output.objectId()) || !locations.add(output.opaqueUri())) {
            throw new IllegalStateException(
                    "Tabular export requires distinct ordinal-dense terminal work-unit objects");
        }
        // Singleton is also the historical Feature View layout, so don't apply
        // the new bounded chunk size to historical manifests. Admission enforces
        // the bound for every explicit ordered-cohort job, even one chunk.
        if (count > 1 && (output.rowCount() == 0
                || output.sizeBytes() > TabularOutputCohortContract.MAX_CHUNK_BYTES)) {
            throw new IllegalStateException("Tabular export contains an empty or oversized non-singleton chunk");
        }
    }

    private static String digest(Identity identity, List<GenerationOutput> outputs) {
        MessageDigest digest = Sha256Digests.sha256();
        update(digest, identity.tenantId());
        update(digest, identity.artifactId());
        update(digest, identity.artifactType());
        update(digest, identity.generation());
        update(digest, identity.sourceId());
        update(digest, identity.sourceSnapshot());
        update(digest, identity.executionKind().name());
        update(digest, identity.dependencySet().sha256());
        update(digest, identity.emptyPartitionPolicy().name());
        update(digest, identity.formatId());
        update(digest, Integer.toString(identity.formatMajor()));
        update(digest, Integer.toString(identity.formatMinor()));
        update(digest, identity.schemaSha256().toLowerCase(Locale.ROOT));
        update(digest, identity.writerBuildId());
        outputs.stream().sorted(ORDER).forEach(output -> {
            update(digest, output.sourceObjectId());
            update(digest, output.objectRole());
            update(digest, output.objectId());
            update(digest, output.opaqueUri());
            update(digest, output.checksumSha256().toLowerCase(Locale.ROOT));
            update(digest, Long.toString(output.sizeBytes()));
            update(digest, Long.toString(output.rowCount()));
            update(digest, Integer.toString(output.ordinal()));
            update(digest, output.scope().name());
        });
        // Old manifests remain byte-identical, while receipt-bearing manifests additionally
        // commit to the authoritative backend version. Receipt removal or substitution changes identity.
        if (outputs.stream().anyMatch(output -> !output.s3VersionId().isEmpty())) {
            update(digest, "artifact-storage-receipts-v1");
            outputs.stream().sorted(ORDER).forEach(output -> {
                update(digest, output.objectId());
                update(digest, output.s3VersionId());
            });
        }
        GenerationRevisionDigest.updateManifest(digest, outputs);
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
