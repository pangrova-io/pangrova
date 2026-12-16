package org.pangrova.connector.paimon;

import org.apache.paimon.fs.Path;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.IOException;
import java.util.Iterator;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.common.file.StorageObjectScope;

/**
 * Immutable, size-limited captured membership. A manifest read and a later prepare-row lookup can never
 * silently select different revisions, even if the caller changes its own table or map after construction.
 * Above the budget a separate durable, immutable paged lookup is required; never switch to current keys.
 */
final class PaimonRetainedObjects {
    // Whole-roster verification streams the original rows. This byte budget is not the resident SDK cache.
    private static final long COMPACTION_FROZEN_IDENTITY_BYTES = 256L * 1024 * 1024;
    private final CatalogObjectMembership.Scope scope;
    private final Map<String, Member> exact;
    private final long identityBytes;
    private final CapturedPublication capturedPublication;
    private final PaimonRetainedMemberLookup points;
    private final long capturedCount;
    private final PaimonRetainedObjects parent;
    private final boolean streamingCompaction;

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
        capturedPublication = null;
        points = null;
        capturedCount = exact.size();
        parent = null;
        streamingCompaction = false;
    }

    private PaimonRetainedObjects(CatalogObjectMembership.Scope scope, ReceiptCapture capture,
            CapturedPublication proof) {
        this.scope = scope;
        if (capture.members.isEmpty()) throw new IllegalArgumentException("Invalid pin size");
        this.exact = Map.copyOf(capture.members);
        this.identityBytes = capture.identityBytes;
        this.capturedPublication = proof;
        this.points = null;
        this.capturedCount = exact.size();
        this.parent = null;
        this.streamingCompaction = false;
    }

    private PaimonRetainedObjects(CatalogObjectMembership.Scope scope, long count, long bytes,
            CapturedPublication proof, PaimonRetainedMemberLookup points, boolean streamingCompaction) {
        this.scope = scope;
        this.capturedCount = count;
        this.capturedPublication = proof;
        this.points = points;
        this.exact = Map.of();
        this.identityBytes = bytes;
        this.parent = null;
        this.streamingCompaction = streamingCompaction;
    }

    /** Freeze verified new members without materializing the old snapshot's catalog receipts. */
    private PaimonRetainedObjects(PaimonRetainedObjects parent, PaimonRetainedObjects additions) {
        additions.requireScope(parent.scope);
        this.scope = parent.scope;
        this.parent = parent;
        this.streamingCompaction = parent.streamingCompaction;
        this.capturedCount = Math.addExact(parent.capturedCount, additions.capturedCount);
        this.identityBytes = Math.addExact(parent.identityBytes, additions.identityBytes);
        // A captured parent owns its full original point roster; only the new immutable additions reside here.
        long maxCount = streamingCompaction ? PaimonRetainedPublication.MAX_FROZEN_MEMBERS
                : PaimonManifestClosure.Budget.MAX_OBJECTS;
        long maxBytes = streamingCompaction ? COMPACTION_FROZEN_IDENTITY_BYTES
                : PaimonManifestClosure.Budget.MAX_PATH_BYTES;
        if (capturedCount > maxCount || identityBytes > maxBytes) {
            throw new IllegalArgumentException("Paimon staged candidate exceeds its retained inventory bound");
        }
        this.exact = additions.exact;
        this.points = null;
        this.capturedPublication = null;
    }

    PaimonRetainedObjects withStagedMembers(Map<String, Member> outputs) {
        if (outputs.isEmpty()) return this;
        if (points != null || parent != null) {
            // The stage rejected all overlaps before admitting each immutable new member.
            return new PaimonRetainedObjects(this, new PaimonRetainedObjects(scope, outputs));
        }
        var combined = new HashMap<>(exact);
        combined.putAll(outputs);
        return new PaimonRetainedObjects(scope, combined);
    }

    private record CapturedPublication(String route, String membership) {}

    /**
     * The original compact owner reads durable canonical ordinals in order. Seal
     * those exact rows while constructing the private immutable SDK lookup,
     * rather than sorting a second inventory and copying every receipt again
     * for each accepted snapshot or SDK stage opening.
     */
    static PaimonRetainedObjects captureOrdered(CatalogObjectMembership.Scope scope, long count,
            String membership, ObjectLocation location, Iterator<CatalogObjectMembership.Receipt> rows) {
        PaimonCatalogAppendSession.requireRetainedRoute(scope, location);
        if (count <= 0 || count > PaimonManifestClosure.Budget.MAX_OBJECTS) {
            throw new IllegalArgumentException("Paimon original catalog member inventory exceeds its bound");
        }
        var capture = new ReceiptCapture(scope, count, location, rows);
        var sealed = CatalogObjectMembership.retained(scope, capture);
        String digest = sealed.digest(scope);
        if (sealed.objectCount(scope) != count || !Sha256Digests.equalSha256(digest, membership)) {
            throw new IllegalArgumentException("Paimon publication inventory does not match its accepted membership");
        }
        return new PaimonRetainedObjects(scope, capture,
                new CapturedPublication(location.revisionScopeSha256(), digest));
    }

    /**
     * Verify the complete accepted membership by streaming its original ordinals once before
     * installing a bounded point lookup. The iterator owns its existing per-page checks.
     * This is not an enumerating publication inventory.
     */
    static PaimonRetainedObjects capturePointLookup(CatalogObjectMembership.Scope scope, long count,
            String membership, ObjectLocation location, Iterator<CatalogObjectMembership.Receipt> rows,
            Runnable requireOwner, Function<String, Optional<CatalogObjectMembership.Receipt>> original,
            int cacheObjects, long cacheBytes) {
        return capturePointLookup(scope, count, membership, location, rows, requireOwner, original,
                cacheObjects, cacheBytes, false);
    }

    /** Only an original admitted compaction may prove a roster larger than the resident SDK inventory. */
    static PaimonRetainedObjects captureCompactionPointLookup(CatalogObjectMembership.Scope scope, long count,
            String membership, ObjectLocation location, Iterator<CatalogObjectMembership.Receipt> rows,
            Runnable requireOwner, Function<String, Optional<CatalogObjectMembership.Receipt>> original,
            int cacheObjects, long cacheBytes) {
        return capturePointLookup(scope, count, membership, location, rows, requireOwner, original,
                cacheObjects, cacheBytes, true);
    }

    private static PaimonRetainedObjects capturePointLookup(CatalogObjectMembership.Scope scope, long count,
            String membership, ObjectLocation location, Iterator<CatalogObjectMembership.Receipt> rows,
            Runnable requireOwner, Function<String, Optional<CatalogObjectMembership.Receipt>> original,
            int cacheObjects, long cacheBytes, boolean compaction) {
        long maxObjects = compaction ? PaimonRetainedPublication.MAX_FROZEN_MEMBERS
                : PaimonManifestClosure.Budget.MAX_OBJECTS;
        long maxIdentityBytes = compaction ? COMPACTION_FROZEN_IDENTITY_BYTES
                : PaimonManifestClosure.Budget.MAX_PATH_BYTES;
        if (count <= 0 || count > maxObjects) {
            throw new IllegalArgumentException("Paimon original catalog member inventory exceeds its bound");
        }

        PaimonCatalogAppendSession.requireRetainedRoute(scope, location);
        requireOwner.run();
        String scheme = java.net.URI.create(scope.tableRoot()).getScheme();
        var bounded = new Iterator<CatalogObjectMembership.Receipt>() {
            private long seen;
            private long capturedBytes;
            @Override public boolean hasNext() { return rows.hasNext(); }
            @Override public CatalogObjectMembership.Receipt next() {
                if (seen >= count) throw new IllegalArgumentException("Paimon member count exceeded");
                var row = rows.next();
                String uri = StorageObjectScope.object(scheme, scope.tableRoot(), row.uri());
                if (!uri.equals(row.uri())) throw new IllegalArgumentException("Noncanonical Paimon member key");
                String relative = uri.substring(scope.tableRoot().length() + 1);
                var revision = location.exactRevision(relative, row.version(), row.bytes());
                var member = new Member(row.namespaceId(), revision, row.sha256());
                long bytes = uri.getBytes(StandardCharsets.UTF_8).length + member.identityBytes();
                if (bytes > maxIdentityBytes - capturedBytes) {
                    throw new IllegalArgumentException("Paimon original catalog member inventory exceeds its bound");
                }
                capturedBytes += bytes;
                ++seen;
                return row;
            }
        };
        var sealed = CatalogObjectMembership.retained(scope, bounded);
        String digest = sealed.digest(scope);
        if (sealed.objectCount(scope) != count || !Sha256Digests.equalSha256(digest, membership)) {
            throw new IllegalArgumentException("Paimon publication inventory does not match its accepted membership");
        }
        requireOwner.run();
        return new PaimonRetainedObjects(scope, count, bounded.capturedBytes,
                new CapturedPublication(location.revisionScopeSha256(), digest),
                new PaimonRetainedMemberLookup(scope, location, cacheObjects, cacheBytes, requireOwner, original),
                compaction);
    }

    /** Builds a compact immutable lookup once; the caller still proves the original publication before use. */
    static PaimonRetainedObjects captureReceipts(CatalogObjectMembership.Scope scope, ObjectLocation location,
            Iterator<CatalogObjectMembership.Receipt> rows) {
        var capture = new ReceiptCapture(scope, PaimonManifestClosure.Budget.MAX_OBJECTS, location, rows);
        while (capture.hasNext()) capture.next();
        return new PaimonRetainedObjects(scope, capture, null);
    }

    /** Builds one bounded SDK lookup and feeds the original rows to the optional ordered digest. */
    private static final class ReceiptCapture implements Iterator<CatalogObjectMembership.Receipt> {
        private final CatalogObjectMembership.Scope scope;
        private final long count;
        private final String scheme;
        private final ObjectLocation location;
        private final Iterator<CatalogObjectMembership.Receipt> rows;
        private final Map<String, Member> members = new HashMap<>();
        private long identityBytes;

        private ReceiptCapture(CatalogObjectMembership.Scope scope, long count, ObjectLocation location,
                Iterator<CatalogObjectMembership.Receipt> rows) {
            this.scope = scope;
            this.count = count;
            this.scheme = java.net.URI.create(scope.tableRoot()).getScheme();
            this.location = location;
            this.rows = Objects.requireNonNull(rows);
        }

        @Override public boolean hasNext() { return rows.hasNext(); }

        @Override public CatalogObjectMembership.Receipt next() {
            var row = rows.next();
            String uri = StorageObjectScope.object(scheme, scope.tableRoot(), row.uri());
            if (!scope.namespaceId().equals(row.namespaceId()) || members.size() >= count) {
                throw new IllegalArgumentException(
                        "Paimon original receipt differs from its bounded namespace or count");
            }
            String relative = uri.substring(scope.tableRoot().length() + 1);
            var revision = location.exactRevision(relative, row.version(), row.bytes());
            var member = new Member(row.namespaceId(), revision, row.sha256());
            long size = uri.getBytes(StandardCharsets.UTF_8).length + member.identityBytes();
            if (size > PaimonManifestClosure.Budget.MAX_PATH_BYTES - identityBytes
                    || members.putIfAbsent(uri, member) != null) {
                throw new IllegalArgumentException("Paimon original catalog member inventory exceeds its bound");
            }
            identityBytes += size;
            return row;
        }
    }

    void requireScope(CatalogObjectMembership.Scope expected) {
        if (!scope.equals(expected)) throw new IllegalArgumentException("Retained Paimon inventory has another scope");
    }

    /** Verify all identities before exposing even the virtual snapshot. Do not HEAD, LIST, or read data bodies. */
    void requirePublication(CatalogObjectMembership.Scope expected, long count, String membership,
            ObjectLocation location, String warehouse) {
        requireScope(expected);
        if (count != capturedCount) throw new IllegalArgumentException("Paimon publication inventory count differs");
        // A captured proof is reusable only for this exact immutable map and
        // the very same route and original root. Other callers continue to
        // verify every retained identity through the general inventory path.
        if (capturedPublication != null && scope.tableRoot().equals(warehouse)
                && Sha256Digests.equalSha256(capturedPublication.route(), location.revisionScopeSha256())) {
            if (!Sha256Digests.equalSha256(capturedPublication.membership(), membership)) {
                throw new IllegalArgumentException(
                        "Paimon publication inventory does not match its accepted membership");
            }
            return;
        }

        if (points != null || parent != null) {
            throw new IllegalArgumentException("Paged Paimon inventory requires its original accepted storage route");
        }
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
        if (!Sha256Digests.equalSha256(sealed.digest(scope), membership)) {
            throw new IllegalArgumentException("Paimon publication inventory does not match its accepted membership");
        }
    }

    /** The catalog, not the storage provider's ETag, attests the digest of an acknowledged immutable version. */
    record Member(String namespace, ExactObjectRevision revision, String sha256) {
        public Member {
            Objects.requireNonNull(revision);
            if (namespace == null || namespace.isBlank()
                    || !Sha256Digests.isSha256Hex(sha256)) {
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

    /** Exact point read with no object HEAD, LIST or implicit fallback. */
    Optional<Member> findMember(String uri) throws IOException {
        if (points != null) return points.find(uri);
        var local = Optional.ofNullable(exact.get(uri));
        return local.isPresent() || parent == null ? local : parent.findMember(uri);
    }

    Map<String, Member> members() {
        if (points != null || parent != null) {
            throw new IllegalStateException("Paged Paimon lookup cannot enumerate a full memory map");
        }
        return exact;
    }
    long identityBytes() { return identityBytes; }
    long memberCount() { return capturedCount; }

    Verified verify(ObjectStoreAccessor store, ObjectLocation location, Path path, String relative)
            throws IOException {

        var member = findMember(path.toString()).orElseThrow(
                () -> new IOException("No retained Paimon object admission"));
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
