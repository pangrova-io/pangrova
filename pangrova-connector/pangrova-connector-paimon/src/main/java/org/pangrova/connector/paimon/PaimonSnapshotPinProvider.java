package org.pangrova.connector.paimon;

import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SnapshotNotExistException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Persists each index attempt's snapshot hold as a Paimon tag without an expiry time. */
final class PaimonSnapshotPinProvider implements SnapshotPinProvider {
    private final Catalog catalog;

    PaimonSnapshotPinProvider(Catalog catalog) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
    }

    @Override
    public void pinSnapshot(String catalogName, String schemaName, String tableName,
                            String snapshotToken, SnapshotPinOwner owner) {
        pinLoaded(schemaName, tableName, load(schemaName, tableName), snapshotToken, owner, null);
    }

    @Override
    public void pinScalarSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
        // Preserve ordinary Paimon acquisition. Its SDK tag mutation does not
        // prove an incarnation-atomic release, so unpinScalarSnapshot remains unsupported.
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
        requireExact(taggedSnapshot(observed, tag), snapshotId, tag);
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
        FileStoreTable table = load(schemaName, tableName);
        long snapshotId = snapshotId(snapshotToken);
        if (exactTagExists(table, owner, snapshotToken, snapshotId)) {
            table.deleteTag(tag(owner, snapshotToken));
        }
    }

    @Override
    public void validateSnapshotPin(String catalogName, String schemaName, String tableName,
                                    String snapshotToken, SnapshotPinOwner owner) {
        FileStoreTable table = load(schemaName, tableName);
        long snapshotId = snapshotId(snapshotToken);
        if (!exactTagExists(table, owner, snapshotToken, snapshotId)) {
            throw new SnapshotExpiredException(snapshotToken,
                    "Paimon index snapshot pin is absent for " + owner.id());
        }
    }

    @Override
    public List<String> getPinnedSnapshots(String catalogName, String schemaName, String tableName) {
        return snapshotTokens(schemaName, tableName).stream().distinct().toList();
    }

    @Override
    public List<SnapshotPinReference> getSnapshotPinsForIndex(
            String catalogName, String schemaName, String tableName, String indexId) {
        FileStoreTable table = load(schemaName, tableName);
        List<SnapshotPinReference> result = new ArrayList<>();
        String prefix = SnapshotPinTags.indexPrefix(indexId);
        for (var entry : table.tagManager().tags().entrySet()) {
            for (String tag : entry.getValue()) {
                if (!tag.startsWith(prefix)) {
                    continue;
                }
                SnapshotPinTags.DecodedSnapshotPin decoded = SnapshotPinTags.decode(tag, indexId);
                if (decoded != null) {
                    requireExact(entry.getKey().id(), snapshotId(decoded.snapshotToken()), tag);
                    result.add(new SnapshotPinReference(decoded.snapshotToken(),
                            new SnapshotPinOwner(indexId, decoded.generation(), decoded.attemptId())));
                    continue;
                }
                throw new IllegalStateException("Unqualified snapshot pin tag requires reconciliation: " + indexId);
            }
        }
        return result.stream().distinct().toList();
    }

    private List<String> snapshotTokens(String schemaName, String tableName) {
        FileStoreTable table = load(schemaName, tableName);
        List<String> result = new ArrayList<>();
        for (var entry : table.tagManager().tags().entrySet()) {
            for (String tag : entry.getValue()) {
                if (!tag.startsWith(SnapshotPinTags.PREFIX)) {
                    continue;
                }
                SnapshotPinTags.DecodedSnapshotPin decoded = SnapshotPinTags.decodeAny(tag);
                if (decoded != null) {
                    requireExact(entry.getKey().id(), snapshotId(decoded.snapshotToken()), tag);
                    result.add(decoded.snapshotToken());
                    continue;
                }
                // Unknown names cannot authorize detach; retain the actual SDK snapshot.
                result.add(Long.toString(entry.getKey().id()));
            }
        }
        return List.copyOf(result);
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

    private static Long taggedSnapshot(FileStoreTable table, String tagName) {
        return taggedSnapshot(table.tagManager().tags(), tagName);
    }

    private static Long taggedSnapshot(Map<Snapshot, List<String>> tags, String tagName) {
        Long result = null;
        for (var entry : tags.entrySet()) {
            if (entry.getValue().contains(tagName)) {
                if (result != null) {
                    throw new IllegalStateException("Paimon tag resolves to multiple snapshots: " + tagName);
                }
                result = entry.getKey().id();
            }
        }
        return result;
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
        Long actual = taggedSnapshot(table, name);
        if (actual == null) {
            return false;
        }
        requireExact(actual, snapshotId, name);
        return true;
    }

    private static String tag(SnapshotPinOwner owner, String snapshotToken) {
        return SnapshotPinTags.forSnapshot(owner.indexId(), owner.generation(), owner.attemptId(), snapshotToken);
    }

    private static void requireExact(Long actual, long expected, String tag) {
        if (actual == null || actual != expected) {
            throw new IllegalStateException("Paimon index pin " + tag + " differs from its snapshot");
        }
    }
}
