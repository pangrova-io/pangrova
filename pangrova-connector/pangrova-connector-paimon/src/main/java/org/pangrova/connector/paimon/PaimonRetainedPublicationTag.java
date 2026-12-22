package org.pangrova.connector.paimon;

import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.crypto.Sha256Digests;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

/**
 * A permanent SDK tag for an accepted publication, never one tag per transient Dataset owner.
 * Catalog assembly must already own the physical root exclusively. No name lookup, branch mutation,
 * tag deletion, public SDK route or physical expiry permission is provided here.
 */
@Internal
public final class PaimonRetainedPublicationTag {
    private static final String PREFIX = "pangrova_publication_v1_";

    private PaimonRetainedPublicationTag() {}

    /** Converges the exact published snapshot to a permanent SDK tag on its admitted physical root. */
    public static String ensure(PaimonRetainedPublication publication, byte[] requestWire, FileStoreTable table) {
        var root = publication.root();
        return ensurePhysical(table, root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint(), requireSnapshot(publication, requestWire), publication.fingerprint());
    }

    /** The accepted canonical wire and independently sealed publication must identify the same SDK snapshot. */
    public static Snapshot requireSnapshot(PaimonRetainedPublication publication, byte[] requestWire) {
        return PaimonAcceptedSnapshot.require(publication, requestWire);
    }

    /** Same checked primitive exercised with a genuine local SDK table; never grants catalog authority. */
    static String ensurePhysical(FileStoreTable table, String uuid, String location, String schemaFingerprint,
            Snapshot selected, String fingerprint) {
        if (!Sha256Digests.isSha256Hex(fingerprint)) {
            throw new IllegalArgumentException("Invalid accepted Paimon fingerprint");
        }
        requireIdentity(table, uuid, location, schemaFingerprint);
        String tag = PREFIX + fingerprint;
        var existing = table.tagManager().get(tag);
        if (existing.isEmpty()) {
            if (!table.snapshotManager().snapshotExists(selected.id())
                    || !selected.equals(table.snapshotManager().snapshot(selected.id()))) {
                throw new IllegalStateException("Physical Paimon snapshot differs from the accepted SDK receipt");
            }
            table.createTag(tag, selected.id(), null);
        }
        requireIdentity(table, uuid, location, schemaFingerprint);
        var durable = table.tagManager().get(tag).orElseThrow(
                () -> new IllegalStateException("Permanent publication tag is not acknowledged"));
        if (!selected.equals(durable.trimToSnapshot()) || durable.getTagTimeRetained() != null) {
            throw new IllegalStateException("Publication tag differs from the exact snapshot or has finite retention");
        }
        return tag;
    }

    static boolean publicationTag(String name) {
        return name != null && name.regionMatches(true, 0, PREFIX, 0, PREFIX.length());
    }

    static void requireOrdinaryTag(String tag) {
        // The SDK embeds names in a single path component, including for delete and rollback.
        if (tag != null && (tag.indexOf('/') >= 0 || tag.indexOf('\\') >= 0)) {
            throw new IllegalArgumentException("Paimon references require one path component");
        }
        SnapshotPinTags.requireOrdinaryReference(tag);
        if (publicationTag(tag)) {
            throw new IllegalArgumentException("Publication retention tag is reserved for the catalog authority");
        }
    }

    private static void requireIdentity(FileStoreTable table, String uuid, String location, String schemaFingerprint) {
        PaimonTableIdentity.requireSame(table, uuid, location, schemaFingerprint, "Retain Paimon publication");
        if (!"main".equals(table.snapshotManager().branch())) {
            throw new IllegalStateException("Retained Paimon publication requires its main branch");
        }
    }
}
