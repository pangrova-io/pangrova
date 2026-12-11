package org.pangrova.connector.paimon;

import org.apache.paimon.fs.Path;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.common.file.StorageObjectScope;

/**
 * Immutable, size-limited captured membership. A manifest read and a later prepare-row lookup can never
 * silently select different revisions, even if the caller changes its own table or map after construction.
 * Above the budget a separate durable, immutable paged lookup is required; never switch to current keys.
 */
final class PaimonRetainedObjects {
    private final CatalogObjectMembership.Scope scope;
    private final Map<String, Member> exact;
    private final long identityBytes;

    PaimonRetainedObjects(CatalogObjectMembership.Scope scope, Map<String, Member> source) {
        this.scope = Objects.requireNonNull(scope);
        Objects.requireNonNull(source);
        if (source.isEmpty() || source.size() > PaimonManifestClosure.Budget.MAX_OBJECTS) {
            throw new IllegalArgumentException("Invalid pin size");
        }
        var copy = new HashMap<String, Member>();
        long bytes = 0;
        String provider = java.net.URI.create(scope.tableRoot()).getScheme();
        for (var e : source.entrySet()) {
            String uri = StorageObjectScope.object(provider, scope.tableRoot(), e.getKey());
            var item = e.getValue();
            if (!scope.namespaceId().equals(item.namespace())) {
                throw new IllegalArgumentException("Pin namespace differs");
            }
            bytes += uri.getBytes(StandardCharsets.UTF_8).length + item.identityBytes();
            if (bytes > PaimonManifestClosure.Budget.MAX_PATH_BYTES
                    || copy.size() >= PaimonManifestClosure.Budget.MAX_OBJECTS) {
                throw new IllegalArgumentException("Paimon retained input exceeds its inventory budget");
            }
            copy.put(uri, item);
        }
        exact = Map.copyOf(copy);
        identityBytes = bytes;
    }

    void requireScope(CatalogObjectMembership.Scope expected) {
        if (!scope.equals(expected)) throw new IllegalArgumentException("Retained Paimon inventory has another scope");
    }

    /** Verify all identities before exposing even the virtual snapshot. Do not HEAD, LIST, or read data bodies. */
    void requirePublication(CatalogObjectMembership.Scope expected, long count, String membership,
            ObjectLocation location, String warehouse) {
        requireScope(expected);
        if (count != exact.size()) throw new IllegalArgumentException("Paimon publication inventory count differs");
        var ordered = exact.entrySet().stream().map(entry -> {
            var item = entry.getValue();
            var rev = item.revision();
            String relative = location.requireRevisionPath(location.profile().type(), rev);
            if (!entry.getKey().equals(warehouse + "/" + relative)) {
                throw new IllegalArgumentException("Paimon publication receipt has another physical object key");
            }
            var row = new CatalogObjectMembership.Receipt(item.namespace(), entry.getKey(), rev.versionId(),
                    rev.sizeBytes(), item.sha256());
            return Map.entry(entry.getKey().getBytes(StandardCharsets.UTF_8), row);
        }).sorted(Map.Entry.comparingByKey(java.util.Arrays::compareUnsigned)).map(Map.Entry::getValue).iterator();
        var sealed = CatalogObjectMembership.retained(scope, ordered);
        if (!org.pangrova.common.crypto.Sha256Digests.equalSha256(sealed.digest(scope), membership)) {
            throw new IllegalArgumentException("Paimon publication inventory does not match its accepted membership");
        }
    }

    /** The catalog, not the storage provider's ETag, attests the digest of an acknowledged immutable version. */
    record Member(String namespace, ExactObjectRevision revision, String sha256) {
        public Member {
            Objects.requireNonNull(revision);
            if (namespace == null || namespace.isBlank()
                    || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid Paimon retained object witness");
            }
        }
        long identityBytes() {
            return (long) namespace.getBytes(StandardCharsets.UTF_8).length
                    + revision.objectKey().getBytes(StandardCharsets.UTF_8).length
                    + revision.versionId().getBytes(StandardCharsets.UTF_8).length
                    + revision.scopeSha256().length() + sha256.length();
        }
    }

    Map<String, Member> members() { return exact; }
    long identityBytes() { return identityBytes; }

    Verified verify(ObjectStoreAccessor store, ObjectLocation location, Path path, String relative)
            throws IOException {
        var member = exact.get(path.toString());
        if (member == null) throw new IOException("No retained Paimon object admission");
        return verifyMember(store, location, relative, member);
    }

    static Verified verifyMember(ObjectStoreAccessor store, ObjectLocation location, String relative, Member member)
            throws IOException {
        var revision = member.revision();
        try {
            if (!relative.equals(location.requireRevisionPath(store.storageType(), revision))) {
                throw new IOException("Retained Paimon object belongs to another key");
            }
            var stat = store.statRevision(location, revision);
            if (!relative.equals(stat.path()) || revision.sizeBytes() != stat.size()
                    || !revision.versionId().equals(stat.immutableVersionId())) {
                throw new IOException("Retained Paimon object differs from its admitted revision");
            }
            return new Verified(member, stat);
        } catch (PangrovaException failure) {
            // A missing/corrupt admitted version is NOT a missing path or a reason to discover a current directory.
            throw new IOException("Retained Paimon object version is unavailable or out of scope", failure);
        }
    }

    record Verified(Member member, FileStat stat) {}
}
