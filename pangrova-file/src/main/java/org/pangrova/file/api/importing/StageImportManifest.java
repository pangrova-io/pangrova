package org.pangrova.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Exact sealed source versions for a copy-to-managed import; no credentials or bearer capabilities. */
@Experimental
public record StageImportManifest(UUID importId, String tenantId, String principal, String executionId,
        UUID stageId, Instant stageRevision, String profileName, UUID profileIncarnation, long profileRevision,
        String destinationTableId, String backendSha256, Instant discoveredAt, List<Source> sources) {
    public static final int MAX_SOURCES = 4096;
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

    /** ETag is independent provider metadata, not an immutable version nor a content checksum. */
    public record Source(String relativePath, String immutableVersion, String etag, long sizeBytes) {
        public Source {
            requirePath(relativePath);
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
            if (!equalHash(source.sha256(), receipt.sourceSha256())
                    || !equalHash(backendSha256, receipt.backendSha256())
                    || source.sizeBytes() != receipt.object().size()
                    || !equalHash(Sha256Digests.sha256Hex(tenantId), receipt.object().tenantScope())) {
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

    public StageImportManifest {
        Objects.requireNonNull(importId);
        Objects.requireNonNull(stageId);
        Objects.requireNonNull(stageRevision);
        Objects.requireNonNull(profileIncarnation);
        Objects.requireNonNull(discoveredAt);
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
            out.writeInt(1);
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
            text(out, discoveredAt.toString());
            out.writeInt(sources.size());
            for (Source source : sources) text(out, source.sha256());
        });
    }

    /** Resolves only a source in this sealed manifest. */
    public Source requireSource(String sourceSha256) {
        requireHash(sourceSha256);
        return sources.stream().filter(source -> equalHash(source.sha256(), sourceSha256)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Source is outside exact Stage manifest"));
    }

    /** Builds only the exact source projection admitted to a Worker. */
    public CopyScope copyScope(String sourceSha256) {
        return new CopyScope(tenantId, profileName, backendSha256, requireSource(sourceSha256));
    }

    /** Checks exact source length, tenant and approved managed backend. */
    public void requireReceipt(CopyReceipt receipt) {
        copyScope(receipt.sourceSha256()).requireReceipt(receipt);
    }

    /** Rejects ambiguous or escaping relative object keys. */
    public static void requirePath(String path) {
        requireText(path);
        if (path.startsWith("/") || path.indexOf('%') >= 0 || path.indexOf('\\') >= 0
                || path.indexOf('?') >= 0 || path.indexOf('#') >= 0
                || List.of(path.split("/", -1)).stream()
                        .anyMatch(segment -> segment.isEmpty() || segment.equals(".") || segment.equals(".."))) {
            throw new IllegalArgumentException("Stage source requires a normalized relative object key");
        }
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.getBytes(StandardCharsets.UTF_8).length > MAX_TEXT_BYTES
                || value.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid bounded Stage import identity");
        }
    }

    private static boolean equalHash(String left, String right) {
        return Sha256Digests.isSha256Hex(left) && Sha256Digests.isSha256Hex(right)
                && MessageDigest.isEqual(left.getBytes(StandardCharsets.US_ASCII),
                        right.getBytes(StandardCharsets.US_ASCII));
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
    private interface Encoding { void write(DataOutputStream out) throws IOException; }

    private static String digest(Encoding encoding) {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            encoding.write(out);
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
