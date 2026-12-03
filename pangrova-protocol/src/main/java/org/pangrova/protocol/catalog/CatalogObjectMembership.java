package org.pangrova.protocol.catalog;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.Locale;
import java.util.Objects;

/**
 * Versioned commitment to a format-selected set of immutable objects. This is neither a
 * publication authority nor a complete manifest traversal; formats supply the required keys,
 * and the catalog supplies independently acknowledged receipts. No SDK or credentials enter the wire identity.
 */
public final class CatalogObjectMembership {
    private static final int MAX_TEXT = 8192;
    private final Scope scope;
    private final String digest;
    private final long objectCount;

    private CatalogObjectMembership(Scope scope, String digest, long objectCount) {
        this.scope = scope;
        this.digest = digest;
        this.objectCount = objectCount;
    }

    /** Immutable storage deployment identity, excluding renewable credentials, and one exact table directory. */
    public record Scope(String namespaceId, String tableRoot) {
        public Scope {
            bytes(namespaceId);
            bytes(tableRoot);
            StorageObjectScope.canonical(URI.create(tableRoot).getScheme(), tableRoot);
            if (tableRoot.endsWith("/")) throw new IllegalArgumentException("Expected an exact table directory");
        }
    }

    /** Exact format-selected object. A size of -1 means the source metadata did not specify a size. */
    public record Required(String uri, long expectedBytes) {
        public Required {
            bytes(uri);
            if (expectedBytes < -1) throw new IllegalArgumentException("Invalid selected object size");
        }
    }

    /** Storage acknowledgment in an explicit deployment; version IDs are opaque, not ETags or current key metadata. */
    public record Receipt(String namespaceId, String uri, String version, long bytes, String sha256) {
        public Receipt {
            CatalogObjectMembership.bytes(namespaceId);
            CatalogObjectMembership.bytes(uri);
            CatalogObjectMembership.bytes(version);
            if (version.equals("null") || bytes < 0 || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid immutable object receipt");
            }
        }
    }

    /**
     * Provider-neutral typed receipt from the shared filesystem SPI plus independently observed content digest.
     * This adapter validates identities without reading either provider, and confers no publication or deletion right.
     */
    public record ExactReceipt(String uri, ExactObjectRevision revision, String sha256) {
        public ExactReceipt {
            bytes(uri);
            Objects.requireNonNull(revision);
            if (!Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Exact object receipt requires an independent content digest");
            }
        }

        /** Convert to the existing canonical v1 membership row only within the exact original storage route. */
        public Receipt toMembershipReceipt(Scope scope) {
            String provider = revision.provider().name().toLowerCase(Locale.ROOT);
            StorageObjectScope.object(provider, scope.tableRoot(), uri);
            if (!Sha256Digests.equalSha256(scope.namespaceId(), revision.scopeSha256())
                    || !("/" + revision.objectKey()).equals(URI.create(uri).getRawPath())) {
                throw new IllegalArgumentException("Exact object receipt differs from its original route or key");
            }
            return new Receipt(scope.namespaceId(), uri, revision.versionId(), revision.sizeBytes(), sha256);
        }
    }

    /** Only reveal the seal for the same authority and root that supplied the admitted rows. */
    public String digest(Scope expected) {
        requireScope(expected);
        return digest;
    }

    /** Count of the actual verified stream, not a caller-reported count. */
    public long objectCount(Scope expected) {
        requireScope(expected);
        return objectCount;
    }

    private void requireScope(Scope expected) {
        if (!scope.equals(expected)) throw new IllegalArgumentException("Membership belongs to another namespace");
    }

    /**
     * Both cursors are unique URIs sorted by unsigned UTF-8 bytes. No complete list or object is buffered.
     * Canonical v1: big-endian u32-length-prefixed UTF-8 domain, namespace, root, then for each required
     * object its length-prefixed URI and version, u64 byte size, and 32 raw SHA-256 bytes.
     */
    public static CatalogObjectMembership verify(Scope scope, Iterator<Required> selected, Iterator<Receipt> trusted) {
        return consume(scope, Objects.requireNonNull(selected), trusted);
    }

    /** Same canonical digest as v1, with no loss of validation at the typed provider receipt boundary. */
    public static CatalogObjectMembership verifyExact(Scope scope, Iterator<Required> selected,
            Iterator<ExactReceipt> trusted) {
        Objects.requireNonNull(trusted);
        return verify(scope, selected, new Iterator<Receipt>() {
            @Override public boolean hasNext() { return trusted.hasNext(); }
            @Override public Receipt next() { return trusted.next().toMembershipReceipt(scope); }
        });
    }

    /** Recompute the digest of rows retained by the catalog, not a substitute for format closure discovery. */
    public static CatalogObjectMembership retained(Scope scope, Iterator<Receipt> trusted) {
        return consume(scope, null, trusted);
    }

    private static CatalogObjectMembership consume(Scope scope, Iterator<Required> selected,
            Iterator<Receipt> trusted) {
        Objects.requireNonNull(scope);
        String scheme = URI.create(scope.tableRoot()).getScheme();
        var hash = Sha256Digests.sha256();
        field(hash, bytes("pangrova-catalog-object-members-v1"));
        field(hash, bytes(scope.namespaceId()));
        field(hash, bytes(scope.tableRoot()));
        byte[] previous = null;
        long count = 0;
        while (trusted.hasNext()) {
            if (selected != null && !selected.hasNext()) {
                throw new IllegalArgumentException("Unselected immutable object receipts");
            }
            var member = trusted.next();
            var required = selected == null ? new Required(member.uri(), member.bytes()) : selected.next();
            if (!scope.namespaceId().equals(member.namespaceId()) || !required.uri().equals(member.uri())
                    || (required.expectedBytes() >= 0 && required.expectedBytes() != member.bytes())) {
                throw new IllegalArgumentException("Object receipt does not match closure or namespace");
            }
            byte[] path = bytes(StorageObjectScope.object(scheme, scope.tableRoot(), required.uri()));
            if (previous != null && Arrays.compareUnsigned(previous, path) >= 0) {
                throw new IllegalArgumentException("Closure must contain unique ordered object identities");
            }
            field(hash, path);
            field(hash, bytes(member.version()));
            hash.update(ByteBuffer.allocate(Long.BYTES).putLong(member.bytes()).array());
            hash.update(HexFormat.of().parseHex(member.sha256()));
            previous = path;
            count = Math.addExact(count, 1);
        }
        if (selected != null && selected.hasNext()) {
            throw new IllegalArgumentException("Missing immutable object receipt");
        }
        return new CatalogObjectMembership(scope, HexFormat.of().formatHex(hash.digest()), count);
    }

    private static byte[] bytes(String text) {
        if (text == null || text.isBlank() || text.length() > MAX_TEXT || text.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(text)) {
            throw new IllegalArgumentException("Invalid object identity component");
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static void field(MessageDigest hash, byte[] bytes) {
        hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        hash.update(bytes);
    }
}
