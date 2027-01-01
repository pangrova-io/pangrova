package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Reopen only previously elected, sealed APPEND fragments. No new Worker or object can be issued here. */
@Internal
public final class IcebergAppendWinner {
    private IcebergAppendWinner() {}

    /** Caller must independently verify the original journal fingerprint and approved output-binding bytes. */
    public static Map<String, CatalogObjectMembership.Receipt> receipts(CatalogWriteObjectReservation.Plan plan,
            String outputHandle, List<byte[]> winners) {
        if (winners.isEmpty() || winners.size() > IcebergCatalogPublication.MAX_MEMBERS) {
            throw new IllegalArgumentException("Missing or excessive elected Iceberg attempts");
        }
        var members = new LinkedHashMap<String, CatalogObjectMembership.Receipt>();
        var partitions = new HashSet<OriginalSdkWriteIssuance.Partition>();
        var tasks = new HashSet<String>();
        long totalBytes = 0;
        for (byte[] bytes : winners) {
            totalBytes = Math.addExact(totalBytes, bytes.length);
            if (totalBytes > 64L * 1024 * 1024) {
                throw new IllegalArgumentException("Elected Iceberg fragments exceed the original journal bound");
            }
            final IcebergIssuedWrite issued;
            if (IcebergPartitionAppendReceipt.isEnvelope(bytes)) {
                var receipt = IcebergPartitionAppendReceipt.decode(bytes);
                issued = receipt.restoreAllocation(plan,outputHandle);
                for (var original : receipt.objects()) {
                    var member = original.toMembershipReceipt(plan.scope());
                    if (members.putIfAbsent(member.uri(),member) != null) {
                        throw new IllegalArgumentException("Repeated elected Iceberg partition member");
                    }
                }
            } else if (IcebergEmptyAppendReceipt.isEnvelope(bytes)) {
                var empty = IcebergEmptyAppendReceipt.decode(bytes);
                empty.requireOperation(IcebergPublicationOperation.APPEND);
                issued = empty.restoreAllocation(plan, outputHandle);
            } else {
                var receipt = IcebergWorkerWriteReceipt.decode(bytes);
                receipt.requireOperation(IcebergPublicationOperation.APPEND);
                issued = receipt.restoreAllocation(plan, outputHandle);
                var member = receipt.object().toMembershipReceipt(plan.scope());
                if (members.putIfAbsent(member.uri(), member) != null) {
                    throw new IllegalArgumentException("Repeated elected Iceberg object");
                }
            }
            if (!plan.executionId().equals(issued.executionId()) || !partitions.add(issued.partition())
                    || !tasks.add(issued.taskId())) {
                throw new IllegalArgumentException("Repeated or foreign elected Iceberg task");
            }
        }
        return Map.copyOf(members);
    }

    /** A same-sized, byte-identical, or same-key sibling version is not the original winning receipt. */
    public static void requireOriginals(Map<String, CatalogObjectMembership.Receipt> elected,
            Map<String, CatalogObjectMembership.Receipt> admitted) {
        for (var entry : elected.entrySet()) {
            if (!entry.getKey().equals(entry.getValue().uri()) || !entry.getValue().equals(admitted.get(entry.getKey()))) {
                throw new IllegalArgumentException("Accepted object differs from its original elected Iceberg receipt");
            }
        }
    }
}
