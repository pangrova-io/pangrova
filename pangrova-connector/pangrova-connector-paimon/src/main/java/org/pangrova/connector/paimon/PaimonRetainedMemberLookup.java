package org.pangrova.connector.paimon;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

/** Bounded point lookup scoped to one admitted SDK read, not a replacement for publication verification. */
final class PaimonRetainedMemberLookup {
    private static final int INITIAL_CACHE_SIZE = 16;
    private static final float LOAD_FACTOR = 0.75f;

    private record Entry(PaimonRetainedObjects.Member member, long bytes) {}

    private final CatalogObjectMembership.Scope scope;
    private final String scheme;
    private final ObjectLocation location;
    private final Runnable requireOwner;
    private final Function<String, Optional<CatalogObjectMembership.Receipt>> original;
    private final int maxObjects;
    private final long maxBytes;
    private final Map<String, Entry> entries = new LinkedHashMap<>(INITIAL_CACHE_SIZE, LOAD_FACTOR, true);
    private long usedBytes;

    PaimonRetainedMemberLookup(CatalogObjectMembership.Scope scope, ObjectLocation location,
            int maxObjects, long maxBytes, Runnable requireOwner,
            Function<String, Optional<CatalogObjectMembership.Receipt>> original) {
        PaimonCatalogAppendSession.requireRetainedRoute(scope, location);
        if (maxObjects <= 0 || maxObjects > PaimonManifestClosure.Budget.MAX_OBJECTS
                || maxBytes <= 0 || maxBytes > PaimonManifestClosure.Budget.MAX_PATH_BYTES) {
            throw new IllegalArgumentException("Invalid original Paimon member cache budget");
        }
        this.scope = scope;
        this.scheme = URI.create(scope.tableRoot()).getScheme();
        this.location = location;
        this.requireOwner = Objects.requireNonNull(requireOwner);
        this.original = Objects.requireNonNull(original);
        this.maxObjects = maxObjects;
        this.maxBytes = maxBytes;
    }

    Optional<PaimonRetainedObjects.Member> find(String uri) throws IOException {
        String key = StorageObjectScope.object(scheme, scope.tableRoot(), uri);
        if (!key.equals(uri)) throw new IOException("Paimon member lookup requires an exact canonical object key");
        var cached = cached(key);
        // Cache access is local only. Validate ownership once before exposing a hit;
        // the potentially blocking catalog point read must still be fenced on both sides.
        requireOwner.run();
        if (cached.isPresent()) return cached;
        var receipt = original.apply(key);
        requireOwner.run();
        if (receipt.isEmpty()) return Optional.empty();
        var row = receipt.orElseThrow();
        if (!key.equals(row.uri()) || !scope.namespaceId().equals(row.namespaceId())) {
            throw new IOException("Paimon retained lookup differs from the original object key or namespace");
        }
        var revision = location.exactRevision(key.substring(scope.tableRoot().length() + 1),
                row.version(), row.bytes());
        var member = new PaimonRetainedObjects.Member(row.namespaceId(), revision, row.sha256());
        return Optional.of(store(key, member));
    }

    private synchronized Optional<PaimonRetainedObjects.Member> cached(String key) {
        return Optional.ofNullable(entries.get(key)).map(Entry::member);
    }

    private synchronized PaimonRetainedObjects.Member store(String key, PaimonRetainedObjects.Member member)
            throws IOException {
        var previous = entries.get(key);
        if (previous != null) {
            if (!previous.member().equals(member)) {
                throw new IOException("Concurrent Paimon lookups disagreed on the original object receipt");
            }
            return previous.member();
        }
        long bytes = Math.addExact(member.identityBytes(), key.getBytes(StandardCharsets.UTF_8).length);
        if (bytes > maxBytes) return member;
        while (entries.size() >= maxObjects || usedBytes > maxBytes - bytes) {
            var eldest = entries.entrySet().iterator();
            usedBytes -= eldest.next().getValue().bytes();
            eldest.remove();
        }
        entries.put(key, new Entry(member, bytes));
        usedBytes += bytes;
        return member;
    }
}
