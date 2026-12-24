package org.pangrova.connector.paimon;

import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import org.apache.paimon.tag.Tag;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SnapshotNotExistException;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Persists each index attempt's snapshot hold as a Paimon tag without an expiry time. */
final class PaimonSnapshotPinProvider implements SnapshotPinProvider {
    private final Catalog catalog;
    private final PaimonIndexScope scope;

    PaimonSnapshotPinProvider(Catalog catalog, PaimonIndexScope scope) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.scope = Objects.requireNonNull(scope);
    }

    @Override
    public void pinSnapshot(String catalogName, String schemaName, String tableName,
                            String snapshotToken, SnapshotPinOwner owner) {
        scope.require(catalogName, schemaName);
        pinLoaded(schemaName, tableName, load(schemaName, tableName), snapshotToken, owner, null);
    }

    @Override
    public void pinScalarSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
        // Preserve ordinary Paimon acquisition. Its SDK tag mutation does not
        // prove an incarnation-atomic release, so unpinScalarSnapshot remains unsupported.
        scope.require(catalogName, schema);
        pinLoaded(schema, table, load(schema, table), snapshot, owner,
                Objects.requireNonNull(physicalOwner, "physicalOwner"));
    }

    private void pinLoaded(String schemaName, String tableName, FileStoreTable table,
            String snapshotToken, SnapshotPinOwner owner, PhysicalSourceOwner expected) {
        requireObservedOwner(table, expected);
        long snapshotId = snapshotId(snapshotToken);
        String tag = tag(owner, snapshotToken);
        if (exactTagExists(table, owner, snapshotToken, snapshotId)) {
            return;
        }
        try {
            // Paimon also resolves snapshots retained by a tag after numbered snapshot expiration.
            table.createTag(tag, snapshotId, null);
        } catch (SnapshotNotExistException expired) {
            throw new SnapshotExpiredException(snapshotToken,
                    "Cannot pin expired Paimon snapshot " + snapshotToken);
        }
        FileStoreTable observed = load(schemaName, tableName);
        requireObservedOwner(observed, expected);
        if (!exactTagExists(observed, owner, snapshotToken, snapshotId)) {
            throw new IllegalStateException("Paimon index pin was not acknowledged");
        }
    }

    private static void requireObservedOwner(FileStoreTable table, PhysicalSourceOwner expected) {
        if (expected != null && (!"main".equals(table.snapshotManager().branch())
                || !Sha256Digests.equalSha256(expected.identity(), PaimonReadBinder.identity(table, null)))) {
            throw new IllegalStateException("Scalar snapshot source incarnation changed");
        }
    }

    @Override
    public void unpinSnapshot(String catalogName, String schemaName, String tableName,
                              String snapshotToken, SnapshotPinOwner owner) {
        scope.require(catalogName, schemaName);
        FileStoreTable table = load(schemaName, tableName);
        long snapshotId = snapshotId(snapshotToken);
        if (exactTagExists(table, owner, snapshotToken, snapshotId)) {
            PaimonBranchTagOperations.deleteAndConfirm(table, tag(owner, snapshotToken));
        }
    }

    @Override
    public void validateSnapshotPin(String catalogName, String schemaName, String tableName,
                                    String snapshotToken, SnapshotPinOwner owner) {
        scope.require(catalogName, schemaName);
        FileStoreTable table = load(schemaName, tableName);
        long snapshotId = snapshotId(snapshotToken);
        if (!exactTagExists(table, owner, snapshotToken, snapshotId)) {
            throw new SnapshotExpiredException(snapshotToken,
                    "Paimon index snapshot pin is absent for " + owner.id());
        }
    }

    @Override
    public List<String> getPinnedSnapshots(String catalogName, String schemaName, String tableName) {
        scope.require(catalogName, schemaName);
        var tags = load(schemaName, tableName).tagManager();
        return tags.tagNames(name -> name.startsWith(SnapshotPinTags.PREFIX)).stream()
                .mapToLong(name -> checkedTarget(name, tags.getOrThrow(name)))
                .sorted().distinct().mapToObj(Long::toString).toList();
    }

    @Override
    public List<SnapshotPinReference> getSnapshotPinsForIndex(
            String catalogName, String schemaName, String tableName, String indexId) {
        scope.require(catalogName, schemaName);
        FileStoreTable table = load(schemaName, tableName);
        List<SnapshotPinReference> result = new ArrayList<>();
        String prefix = SnapshotPinTags.indexPrefix(indexId);
        var tags = table.tagManager();
        for (String tag : tags.tagNames(name -> name.startsWith(prefix))) {
            var decoded = SnapshotPinTags.decode(tag, indexId);
            if (decoded == null) {
                throw new IllegalStateException("Unqualified snapshot pin tag requires reconciliation: " + indexId);
            }
            requireExact(tags.getOrThrow(tag), snapshotId(decoded.snapshotToken()), tag);
            result.add(new SnapshotPinReference(decoded.snapshotToken(),
                    new SnapshotPinOwner(indexId, decoded.generation(), decoded.attemptId())));
        }
        return result.stream().distinct().sorted(java.util.Comparator.comparingLong(
                reference -> snapshotId(reference.snapshotToken()))).toList();
    }

    /** Inspect the SDK tag itself: TagManager.tags() strips retention when it groups by snapshot. */
    static void requirePermanentOwners(FileStoreTable table) {
        var tags = table.tagManager();
        for (String name : tags.tagNames(tag -> SnapshotPinTags.reservedReference(tag)
                || PaimonRetainedPublicationTag.publicationTag(tag))) {
            Tag actual = tags.getOrThrow(name);
            requirePermanent(actual);
            SnapshotPinTags.requireMaterializationTarget(name, actual.id());
            checkedTarget(name, actual);
        }
    }

    private static long checkedTarget(String name, Tag actual) {
        var decoded = SnapshotPinTags.decodeAny(name);
        if (decoded != null) {
            requireExact(actual, snapshotId(decoded.snapshotToken()), name);
        }
        // Unknown names cannot authorize detach; retain the actual SDK snapshot.
        return actual.id();
    }

    private FileStoreTable load(String schemaName, String tableName) {
        try {
            var table = PaimonTableIdentity.loadPhysical(catalog, schemaName, tableName);
            if (table instanceof FileStoreTable fileStore) {
                return fileStore;
            }
            throw new IllegalStateException("Snapshot pins require a Paimon file-store table");
        } catch (Catalog.TableNotExistException missing) {
            throw new IllegalStateException("Paimon table no longer exists for snapshot pinning", missing);
        }
    }

    private static long snapshotId(String snapshotToken) {
        try {
            long id = Long.parseLong(snapshotToken);
            if (id < 0 || !Long.toString(id).equals(snapshotToken)) {
                throw new NumberFormatException("non-canonical Paimon snapshot");
            }
            return id;
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("Invalid Paimon snapshot token", invalid);
        }
    }

    private static boolean exactTagExists(FileStoreTable table, SnapshotPinOwner owner,
            String token, long snapshotId) {
        String name = tag(owner, token);
        var tags = table.tagManager();
        var matching = tags.tagNames(name::equalsIgnoreCase);
        if (matching.isEmpty() && tags.get(name).isEmpty()) {
            return false;
        }
        // A path lookup alone could resolve a differently cased owner on a local filesystem.
        if (!matching.equals(List.of(name))) {
            throw new IllegalStateException("Ambiguous Paimon snapshot pin name");
        }
        requireExact(tags.getOrThrow(name), snapshotId, name);
        return true;
    }

    private static String tag(SnapshotPinOwner owner, String snapshotToken) {
        return SnapshotPinTags.forSnapshot(owner.indexId(), owner.generation(), owner.attemptId(), snapshotToken);
    }

    private static void requireExact(Tag actual, long expected, String tag) {
        requirePermanent(actual);
        if (actual.id() != expected) {
            throw new IllegalStateException("Paimon index pin " + tag + " differs from its snapshot");
        }
    }

    private static void requirePermanent(Tag tag) {
        if (tag.getTagTimeRetained() != null) {
            throw new IllegalStateException("Paimon snapshot owner tag has finite retention");
        }
    }
}
