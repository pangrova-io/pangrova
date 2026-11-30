package org.pangrova.connector.paimon;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.pangrova.common.crypto.Sha256Digests;
import org.apache.paimon.Snapshot;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.JsonSerdeUtil;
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
    private static final int MAX_WIRE = 4 * 1024 * 1024;

    private PaimonRetainedPublicationTag() {}

    /** Converges the exact published snapshot to a permanent SDK tag on its admitted physical root. */
    public static String ensure(PaimonRetainedPublication publication, byte[] requestWire, FileStoreTable table) {
        var root = publication.root();
        return ensurePhysical(table, root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint(), requireSnapshot(publication, requestWire), publication.fingerprint());
    }

    /** The accepted canonical wire and independently sealed publication must identify the same SDK snapshot. */
    public static Snapshot requireSnapshot(PaimonRetainedPublication publication, byte[] requestWire) {
        if (requestWire.length == 0 || requestWire.length > MAX_WIRE) {
            throw new IllegalArgumentException("Invalid retained SDK request size");
        }
        CommitTableRequest request;
        try {
            request = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.readValue(requestWire, CommitTableRequest.class);
            var canonical = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writer()
                    .with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsBytes(request);
            if (!Arrays.equals(canonical, requestWire)) {
                throw new IllegalArgumentException("Noncanonical retained SDK request");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot decode accepted Paimon SDK receipt", failure);
        }
        var root = publication.root();
        var snapshot = request.getSnapshot();
        if (!publication.requestSha256().equals(PaimonSnapshotCommitPolicy.requestDigest(request))
                || !root.tableUuid().toString().equals(request.getTableId())
                || snapshot == null || snapshot.id() != publication.snapshot()
                || snapshot.schemaId() != root.schemaId() || !publication.fingerprint().equals(snapshot.commitUser())) {
            throw new IllegalStateException("SDK request differs from the accepted Paimon publication");
        }
        return snapshot;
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

    static void requireOrdinaryTag(String tag) {
        if (tag != null && tag.startsWith(PREFIX)) {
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
