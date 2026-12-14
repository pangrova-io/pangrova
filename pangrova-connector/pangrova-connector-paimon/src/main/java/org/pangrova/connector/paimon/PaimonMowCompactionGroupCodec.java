package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.IndexManifestEntrySerializer;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;

/** Recompute the same original MOW group on Coordinator and Worker from the retained SDK closure. */
final class PaimonMowCompactionGroupCodec {
    private static final long MAX_SDK_DESCRIPTOR_BYTES = 8L * 1024 * 1024;
    private static final long MAX_SDK_MEMBER_BYTES = 1024L * 1024;

    private PaimonMowCompactionGroupCodec() {}

    static PaimonMowCompactionReference reference(FileStoreTable table, Snapshot parent,
            PaimonMowCompactionEffects.Group group, PaimonRetainedObjects retained,
            CatalogObjectMembership.Scope scope, Runnable checkpoint) throws IOException {
        retained.requireScope(scope);
        if (!group.tableRoot().equals(scope.tableRoot()) || !group.tableRoot().equals(table.location().toString())
                || group.snapshotId() != parent.id() || group.schemaId() != parent.schemaId()) {
            throw new IOException("MOW original group differs from the retained SDK source");
        }
        var receipts = new ArrayList<CatalogObjectMembership.Receipt>();
        long bytes = 0;
        for (var object : group.inputs()) {
            checkpoint.run();
            var member = retained.findMember(object.uri()).orElse(null);
            if (member == null || member.revision().sizeBytes() != object.expectedBytes()) {
                throw new IOException("MOW complete group lacks the admitted exact object version");
            }
            receipts.add(new CatalogObjectMembership.ExactReceipt(object.uri(), member.revision(), member.sha256())
                    .toMembershipReceipt(scope));
            bytes = Math.addExact(bytes, object.expectedBytes());
        }
        var proof = CatalogObjectMembership.verify(scope, group.inputs().iterator(), receipts.iterator());
        return new PaimonMowCompactionReference(parent.id(), group.bucket(), group.files().size(),
                receipts.size(), bytes, sdkDigest(table, parent, group, checkpoint), proof.digest(scope));
    }

    /** The source and exact provider receipts are reopened from the original sealed group. */
    static void require(CompactionPlan.Group issued, PaimonMowCompactionReference observed) throws IOException {
        if (!PaimonMowCompactionReference.fromOriginalGroup(issued).filter(observed::equals).isPresent()) {
            throw new IOException("MOW compaction differs from the original sealed complete bucket");
        }
    }

    private static String sdkDigest(FileStoreTable table, Snapshot parent, PaimonMowCompactionEffects.Group group,
            Runnable checkpoint) throws IOException {
        var hash = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(hash, "pangrova-paimon-fixed-mow-sdk-group-v1");
        Sha256Digests.updateUtf8Frame(hash, table.location().toString());
        Sha256Digests.updateUtf8Frame(hash, Long.toString(parent.id()));
        Sha256Digests.updateUtf8Frame(hash, Long.toString(parent.schemaId()));
        Sha256Digests.updateUtf8Frame(hash, Integer.toString(group.bucket()));
        Sha256Digests.updateUtf8Frame(hash, Integer.toString(table.coreOptions().bucket()));
        Sha256Digests.updateUtf8Frame(hash, Integer.toString(group.files().size()));
        long remaining = MAX_SDK_DESCRIPTOR_BYTES;
        var serializer = new ManifestEntrySerializer();
        for (var file : group.files()) {
            checkpoint.run();
            byte[] sdk = serializer.serializeToBytes(ManifestEntry.create(FileKind.ADD, BinaryRow.EMPTY_ROW,
                    group.bucket(), table.coreOptions().bucket(), file.copyWithoutStats()));
            remaining = field(hash, sdk, remaining);
        }
        if (group.index() != null) {
            checkpoint.run();
            Sha256Digests.updateUtf8Frame(hash, "index");
            byte[] sdk = new IndexManifestEntrySerializer().serializeToBytes(new IndexManifestEntry(
                    FileKind.ADD, BinaryRow.EMPTY_ROW, group.bucket(), group.index()));
            field(hash, sdk, remaining);
        } else {
            Sha256Digests.updateUtf8Frame(hash, "no-index");
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    private static long field(MessageDigest hash, byte[] bytes, long remaining) throws IOException {
        if (bytes.length <= 0 || bytes.length > MAX_SDK_MEMBER_BYTES || bytes.length > remaining - Integer.BYTES) {
            throw new IOException("MOW complete group exceeds its bounded original SDK metadata");
        }
        hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        hash.update(bytes);
        return remaining - Integer.BYTES - bytes.length;
    }
}
