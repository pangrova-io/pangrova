package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Canonical, bounded accepted manifest and original immutable source members. No provider credentials. */
@Internal
public record LanceOriginalSourceInventory(byte[] accepted, List<byte[]> receipts, String membershipSha256,
        LanceCompactionAuthority.StageSource.BTreeContributor btreeContributor) {
    private static final int MAX_WIRE_BYTES = CompactionStageFrames.MAX_COMMAND_BYTES;

    public LanceOriginalSourceInventory {
        accepted = bounded(accepted, MAX_WIRE_BYTES);
        receipts = boundedReceipts(receipts);
        Sha256Digests.requireSha256(membershipSha256, "original Lance source inventory");
    }

    @Override public byte[] accepted() { return accepted.clone(); }
    @Override public List<byte[]> receipts() { return receipts.stream().map(byte[]::clone).toList(); }

    /** Projects only the complete source already reopened by its original catalog authority. */
    public static LanceOriginalSourceInventory from(LanceCompactionAuthority.StageSource original) {
        return new LanceOriginalSourceInventory(original.accepted().toByteArray(),
                original.orderedReceipts().stream().map(LanceReadObjectReceipt::toByteArray).toList(),
                original.completeMembershipSha256(), original.btreeContributor().orElse(null));
    }

    /** Revalidates the canonical provider revisions and full original membership under the admitted catalog. */
    public LanceCompactionAuthority.StageSource reopen(CompactionPlanningRequest request) throws IOException {
        var source = AcceptedSourceSnapshotRef.parseFrom(accepted);
        if (!Arrays.equals(accepted, source.toByteArray())) {
            throw new IOException("Noncanonical original Lance source descriptor");
        }
        var snapshot = SourceSnapshotCodec.decode(source, request.catalog());
        if (!request.tenant().equals(snapshot.tenant()) || !request.table().formatTableUuid().equals(snapshot.tableId())
                || !request.table().location().equals(snapshot.datasetUri())) {
            throw new IOException("Original Lance source inventory changed its admitted table");
        }
        var exact = new ArrayList<CatalogObjectMembership.ExactReceipt>(receipts.size());
        for (byte[] bytes : receipts) {
            var receipt = LanceReadObjectReceipt.parseFrom(bytes);
            if (!Arrays.equals(bytes, receipt.toByteArray())) {
                throw new IOException("Noncanonical original Lance source receipt");
            }
            exact.add(NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), receipt));
        }
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), exact.get(0),
                exact.size() - 1, membershipSha256);
        var original = LanceCompactionAuthority.StageSource.complete(snapshot, request, closure,
                exact.subList(1, exact.size()));
        return btreeContributor == null ? original : original.reopenOriginalBTree(btreeContributor);
    }

    private static byte[] bounded(byte[] value, int limit) {
        if (value == null || value.length == 0 || value.length > limit) {
            throw new IllegalArgumentException("Original Lance source exceeds its wire bound");
        }
        return value.clone();
    }

    private static List<byte[]> boundedReceipts(List<byte[]> values) {
        var snapshot = List.copyOf(values);
        if (snapshot.size() < 2 || snapshot.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS + 1) {
            throw new IllegalArgumentException("Original Lance source receipts exceed their count bound");
        }
        var answer = new ArrayList<byte[]>(snapshot.size());
        int remaining = MAX_WIRE_BYTES;
        for (var bytes : snapshot) {
            answer.add(bounded(bytes, remaining));
            remaining -= bytes.length;
        }
        return List.copyOf(answer);
    }
}
