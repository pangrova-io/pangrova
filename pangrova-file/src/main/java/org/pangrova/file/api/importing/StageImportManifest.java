package org.pangrova.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Exact sealed source versions for a copy-to-managed import; no credentials or bearer capabilities. */
@Experimental
public record StageImportManifest(UUID importId, String tenantId, String principal, String executionId,
        UUID stageId, Instant stageRevision, String profileName, UUID profileIncarnation, long profileRevision,
        String destinationTableId, String backendSha256, StagePublicationMode publicationMode,
        Instant discoveredAt, List<Source> sources) {
    public static final int MAX_SOURCES = StageSourceSelection.MAX_SOURCES;
    private static final int MAX_TEXT_BYTES = 4096;

    private static final long STREAM_HEAP_BYTES = 1024 * 1024;
    private static final long MULTIPART_TARGET_BYTES = 8L * 1024 * 1024;
    private static final long MULTIPART_MAX_PARTS = 10_000;
    private static final long PART_CONTROL_HEAP_BYTES = 4 * 1024;

    /** Conservative bounded per-part control memory in addition to the shared streaming grant. */
    public static long preparationHeapBytes(long sourceBytes, boolean cleanupOnly) {
        if (sourceBytes < 0) throw new IllegalArgumentException("Invalid Stage source size");
        if (cleanupOnly || sourceBytes < MULTIPART_TARGET_BYTES) return STREAM_HEAP_BYTES;
        long parts = Math.min(MULTIPART_MAX_PARTS, 1 + (sourceBytes - 1) / MULTIPART_TARGET_BYTES);
        return Math.addExact(STREAM_HEAP_BYTES, Math.multiplyExact(parts, PART_CONTROL_HEAP_BYTES));
    }

    /** Deterministic media declaration; Worker independently checks its configured FILE MIME policy. */
    public static String mimeType(String relativePath) {
        int index = relativePath.lastIndexOf('.');
        if (index < 0) return "application/octet-stream";
        return switch (relativePath.substring(index + 1).toLowerCase(Locale.ROOT)) {
            case "jpg", "jpeg" -> "image/jpeg";
            case "png" -> "image/png";
            case "webp" -> "image/webp";
            case "pdf" -> "application/pdf";
            case "txt", "md" -> "text/plain";
            case "csv" -> "text/csv";
            case "json" -> "application/json";
            case "mp3" -> "audio/mpeg";
            case "wav" -> "audio/wav";
            case "mp4" -> "video/mp4";
            default -> "application/octet-stream";
        };
    }

    /** ETag is independent provider metadata, not an immutable version nor a content checksum. */
    public record Source(String relativePath, String immutableVersion, String etag, long sizeBytes) {
        public Source {
            RelativeObjectPath.require(relativePath);
            requireText(immutableVersion);
            if (immutableVersion.equals("null") || sizeBytes < 0) {
                throw new IllegalArgumentException("Stage source requires an exact immutable object version");
            }
            etag = Objects.requireNonNullElse(etag, "");
            if (!etag.isEmpty()) requireText(etag);
        }

        /** Canonical identity including exact version, independent of its content digest. */
        public String sha256() {
            return digest(out -> {
                text(out, relativePath);
                text(out, immutableVersion);
                text(out, etag);
                out.writeLong(sizeBytes);
            });
        }
    }

    /** One admitted source projection; a Worker never receives the other manifest entries. */
    public record CopyScope(String tenantId, String profileName, String backendSha256, Source source) {
        public CopyScope {
            requireText(tenantId);
            requireText(profileName);
            requireHash(backendSha256);
            Objects.requireNonNull(source);
        }

        /** Ensures an exact Worker copy belongs to the sealed source and managed backend. */
        public void requireReceipt(CopyReceipt receipt) {
            if (!Sha256Digests.equalSha256(source.sha256(), receipt.sourceSha256())
                    || !Sha256Digests.equalSha256(backendSha256, receipt.backendSha256())
                    || source.sizeBytes() != receipt.object().size()
                    || !Sha256Digests.equalSha256(Sha256Digests.sha256Hex(tenantId), receipt.object().tenantScope())) {
                throw new IllegalArgumentException("Stage copy receipt differs from exact source or destination");
            }
        }
    }

    public record CopyReceipt(String sourceSha256, BlobObjectId object, String backendSha256, String mimeType) {
        public CopyReceipt {
            requireHash(sourceSha256);
            Objects.requireNonNull(object);
            requireHash(backendSha256);
            requireText(mimeType);
        }
    }

    public record VerifiedCopy(CopyReceipt receipt, String governedFileUri) {
        public VerifiedCopy {
            Objects.requireNonNull(receipt);
            requireText(governedFileUri);
            String prefix = "pangrova-blob://v2/" + receipt.object().tenantScope() + "/";
            String suffix = "/" + receipt.object().checksum();
            if (!governedFileUri.startsWith(prefix) || !governedFileUri.endsWith(suffix)
                    || governedFileUri.length() != prefix.length() + 64 + suffix.length()
                    || !Sha256Digests.isSha256Hex(governedFileUri.substring(prefix.length(),
                            prefix.length() + 64))) {
                throw new IllegalArgumentException("Verified FILE URI differs from its immutable content receipt");
            }
        }
    }

    /** A selected exact revision for one original source. The value alone does not establish a joined task. */
    public record JoinedExactCopy(CopyReceipt receipt, ManagedFileRevision revision) {
        public JoinedExactCopy {
            Objects.requireNonNull(receipt);
            Objects.requireNonNull(revision);
            if (!receipt.object().equals(revision.object()) || !receipt.mimeType().equals(revision.mimeType())) {
                throw new IllegalArgumentException("Exact FILE selection differs from its original content receipt");
            }
        }
    }

    public StageImportManifest {
        Objects.requireNonNull(importId);
        Objects.requireNonNull(stageId);
        Objects.requireNonNull(stageRevision);
        Objects.requireNonNull(profileIncarnation);
        Objects.requireNonNull(discoveredAt);
        Objects.requireNonNull(publicationMode, "Stage publication mode");
        requireText(tenantId);
        requireText(principal);
        requireText(executionId);
        requireText(profileName);
        requireText(destinationTableId);
        requireHash(backendSha256);
        if (profileRevision <= 0) throw new IllegalArgumentException("Stage profile revision must be positive");
        if (sources == null || sources.isEmpty() || sources.size() > MAX_SOURCES) {
            throw new IllegalArgumentException("Stage import requires distinct bounded explicit sources");
        }
        sources = List.copyOf(sources).stream().sorted(Comparator.comparing(Source::relativePath)).toList();
        if (sources.stream().map(Source::relativePath).distinct().count() != sources.size()) {
            throw new IllegalArgumentException("Stage import requires distinct bounded explicit sources");
        }
    }

    /** Returns the immutable, canonically ordered source sequence. */
    @Override
    public List<Source> sources() { return List.copyOf(sources); }

    /** Canonical identity of the complete immutable discovery manifest. */
    public String sha256() {
        return digest(out -> {
            out.writeInt(2);
            text(out, importId.toString());
            text(out, tenantId);
            text(out, principal);
            text(out, executionId);
            text(out, stageId.toString());
            text(out, stageRevision.toString());
            text(out, profileName);
            text(out, profileIncarnation.toString());
            out.writeLong(profileRevision);
            text(out, destinationTableId);
            text(out, backendSha256);
            text(out, publicationMode.name());
            text(out, discoveredAt.toString());
            out.writeInt(sources.size());
            for (Source source : sources) text(out, source.sha256());
        });
    }

    /** Resolves only a source in this sealed manifest. */
    public Source requireSource(String sourceSha256) {
        requireHash(sourceSha256);
        return sources.stream().filter(source -> Sha256Digests.equalSha256(source.sha256(), sourceSha256)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Source is outside exact Stage manifest"));
    }

    /** Builds only the exact source projection admitted to a Worker. */
    public CopyScope copyScope(String sourceSha256) {
        return copyScope(requireSource(sourceSha256));
    }

    private CopyScope copyScope(Source source) {
        return new CopyScope(tenantId, profileName, backendSha256, source);
    }

    /** Checks exact source length, tenant and approved managed backend. */
    public void requireReceipt(CopyReceipt receipt) {
        copyScope(receipt.sourceSha256()).requireReceipt(receipt);
    }

    /** One immutable digest lookup for a batch of receipt validations, without changing the sealed manifest. */
    SourceIndex indexSources() {
        return new SourceIndex(this);
    }

    static final class SourceIndex {
        private final StageImportManifest manifest;
        private final Map<String, Source> byDigest;

        private SourceIndex(StageImportManifest manifest) {
            this.manifest = manifest;
            var sources = new HashMap<String, Source>();
            for (Source source : manifest.sources) {
                if (sources.putIfAbsent(source.sha256(), source) != null) {
                    throw new IllegalArgumentException("Stage import requires distinct source identities");
                }
            }
            byDigest = Map.copyOf(sources);
        }

        void requireReceipt(CopyReceipt receipt) {
            requireHash(receipt.sourceSha256());
            Source source = byDigest.get(receipt.sourceSha256());
            if (source == null) throw new IllegalArgumentException("Source is outside exact Stage manifest");
            manifest.copyScope(source).requireReceipt(receipt);
        }
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.getBytes(StandardCharsets.UTF_8).length > MAX_TEXT_BYTES
                || value.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid bounded Stage import identity");
        }
    }

    private static void requireHash(String value) {
        if (!Sha256Digests.isSha256Hex(value)) throw new IllegalArgumentException("SHA-256 identity required");
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    @FunctionalInterface
    private interface Encoding {
        void write(DataOutputStream out) throws IOException;
    }

    private static String digest(Encoding encoding) {
        var digest = Sha256Digests.sha256();
        try (var stream = new DigestOutputStream(OutputStream.nullOutputStream(), digest);
                var out = new DataOutputStream(stream)) {
            encoding.write(out);
            out.flush();
            return HexFormat.of().formatHex(digest.digest());
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
