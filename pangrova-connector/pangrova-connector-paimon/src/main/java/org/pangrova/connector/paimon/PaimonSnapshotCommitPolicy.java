package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Private conformance contract for a catalog-managed Paimon object table.
 * A binding is NOT a physical commit, retention pin, or authorization. Only the catalog
 * that owns the snapshot pointer may call the decision under its own publication transaction.
 * No public SDK, catalog or file-system route installs this candidate.
 */
final class PaimonSnapshotCommitPolicy {
    private static final String PREFIX = "pangrova.snapshot-cas.v1.";
    private static final String PARENT = PREFIX + "parent";
    private static final String MEMBERS = PREFIX + "members";
    private static final int MAX_TEXT = 8192;

    private PaimonSnapshotCommitPolicy() {}

    /** Trusted catalog values, not re-resolved from the request. Revision must rotate even on rollback. */
    record Head(UUID tableId, String branch, String tableRoot, String namespaceId, UUID revision, long snapshotId) {
        Head {
            Objects.requireNonNull(tableId);
            Objects.requireNonNull(revision);
            checkedBytes(branch);
            checkedBytes(namespaceId);
            new CatalogObjectMembership.Scope(namespaceId, tableRoot);
            if (!branch.matches("[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}") || snapshotId < 0) {
                throw new IllegalArgumentException("Expected a scoped object table and nonnegative catalog snapshot");
            }
        }

        CatalogObjectMembership.Scope scope() { return new CatalogObjectMembership.Scope(namespaceId, tableRoot); }

        String commitment() {
            var hash = Sha256Digests.sha256();
            for (var part : new String[]{"paimon-catalog-parent-v1", tableId.toString(), branch, tableRoot,
                    namespaceId, revision.toString(), Long.toString(snapshotId)}) {
                field(hash, checkedBytes(part));
            }
            return HexFormat.of().formatHex(hash.digest());
        }
    }

    /** Only the closure/receipt merge below can produce this attestation. */
    static final class Membership {
        private final CatalogObjectMembership objects;
        private final Map<String, Long> immediate;

        private Membership(CatalogObjectMembership objects, Map<String, Long> immediate) {
            this.objects = objects;
            this.immediate = Map.copyOf(immediate);
        }
    }

    /**
     * Merge independently enumerated format closure and trusted receipts. Require direct SDK
     * roots even for an empty data table; retain only the constant-sized root map.
     */
    static Membership membership(Head head, Snapshot snapshot, Iterator<String> requiredObjects,
            Iterator<CatalogObjectMembership.Receipt> receipts) {
        var immediate = roots(head, snapshot);
        var outstanding = new HashMap<>(immediate);
        var selected = new Iterator<CatalogObjectMembership.Required>() {
            @Override public boolean hasNext() { return requiredObjects.hasNext(); }
            @Override public CatalogObjectMembership.Required next() {
                String path = requiredObjects.next();
                Long size = outstanding.remove(path);
                return new CatalogObjectMembership.Required(path, size == null ? -1 : size);
            }
        };
        var members = CatalogObjectMembership.verify(head.scope(), selected, receipts);
        if (!outstanding.isEmpty()) throw new IllegalArgumentException("Missing snapshot metadata roots");
        return new Membership(members, immediate);
    }

    /** Sealed once by the authorized prepare path; read from immutable redo, never inferred at commit. */
    record Claim(String journalFingerprint, String requestSha256) {
        Claim {
            if (!Sha256Digests.isSha256Hex(journalFingerprint) || !Sha256Digests.isSha256Hex(requestSha256)) {
                throw new IllegalArgumentException("Unsealed Paimon catalog write claim");
            }
        }
    }

    /** Binds every typed wire field including snapshot counters and partition statistics, not just the roots. */
    static String requestDigest(CommitTableRequest request) {
        var digest = Sha256Digests.sha256();
        field(digest, checkedBytes("paimon-1.4.1-catalog-request-v1"));
        try (var output = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                    .writeValue(output, request);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot seal typed Paimon catalog request", failure);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** These properties travel inside the Paimon 1.4.1 snapshot without adding a second pointer. */
    static Map<String, String> properties(Head planned, Membership members) {
        return Map.of(PARENT, planned.commitment(), MEMBERS, members.objects.digest(planned.scope()));
    }

    /**
     * Run under the lock/CAS on the AUTHORITY'S pointer and write claim; validate the original
     * journal fingerprint and independently derived closure, not just request-provided markers.
     * The owner must atomically retain the exact request, membership and next pointer, and check
     * current deployment, schema, permission and non-aborted execution before publication.
     */
    static void requireApplicable(Head current, Claim authoritativeClaim, Membership actualMembers,
            CommitTableRequest request) {
        Snapshot snapshot = Objects.requireNonNull(request.getSnapshot());
        var expected = properties(current, actualMembers);
        if (!current.tableId().toString().equals(request.getTableId())
                || !authoritativeClaim.journalFingerprint().equals(snapshot.commitUser()) || snapshot.version() != 3
                || !authoritativeClaim.requestSha256().equals(requestDigest(request))
                || snapshot.id() != Math.addExact(current.snapshotId(), 1)
                || !roots(current, snapshot).equals(actualMembers.immediate) || snapshot.properties() == null
                || !snapshot.properties().entrySet().containsAll(expected.entrySet())) {
            throw new IllegalStateException("Stale or unverified catalog snapshot publication");
        }
    }

    // These are the direct links in the pinned SDK's Snapshot v3. Descendants still
    // require a trusted format traversal; accepting a caller's list of keys is not a traversal.
    private static Map<String, Long> roots(Head head, Snapshot snapshot) {
        if (snapshot.version() != 3 || snapshot.schemaId() < 0) {
            throw new IllegalArgumentException("Unsupported Paimon snapshot metadata version");
        }
        var result = new HashMap<String, Long>();
        String schema = new org.apache.paimon.schema.SchemaManager(null,
                new org.apache.paimon.fs.Path(head.tableRoot()), head.branch()).toSchemaPath(snapshot.schemaId())
                .toString();
        result.put(schema, -1L);
        String manifests = head.tableRoot() + "/" + org.apache.paimon.utils.FileStorePathFactory.MANIFEST_PATH + "/";
        root(result, manifests, snapshot.baseManifestList(), snapshot.baseManifestListSize());
        root(result, manifests, snapshot.deltaManifestList(), snapshot.deltaManifestListSize());
        if (snapshot.changelogManifestList() != null) {
            root(result, manifests, snapshot.changelogManifestList(), snapshot.changelogManifestListSize());
        } else if (snapshot.changelogManifestListSize() != null) {
            throw new IllegalArgumentException("Missing changelog manifest-list root");
        }
        if (snapshot.indexManifest() != null) root(result, manifests, snapshot.indexManifest(), null);
        if (snapshot.statistics() != null) {
            root(result, head.tableRoot() + "/" + org.apache.paimon.utils.FileStorePathFactory.STATISTICS_PATH + "/",
                    snapshot.statistics(), null);
        }
        return result;
    }

    private static void root(Map<String, Long> roots, String directory, String name, Long size) {
        checkedBytes(name);
        if (name.contains("/") || (size != null && size < 0)
                || roots.putIfAbsent(directory + name, size == null ? -1L : size) != null) {
            throw new IllegalArgumentException("Ambiguous or invalid Paimon snapshot root");
        }
    }

    private static byte[] checkedBytes(String text) {
        if (text == null || text.isBlank() || text.length() > MAX_TEXT || text.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(text)) {
            throw new IllegalArgumentException("Invalid catalog identity component");
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static void field(MessageDigest hash, byte[] bytes) {
        hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        hash.update(bytes);
    }
}
