package org.pangrova.shuffle.server;

import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.server.MetaShuffleLedger.Snapshot;
import org.pangrova.shuffle.server.ShuffleBatchInventory.Window;
import org.pangrova.shuffle.server.ShuffleObjectStorage.ManifestWriteReceipt;
import org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import org.pangrova.shuffle.server.ShuffleServiceModel.BatchIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.CommitCommand;
import org.pangrova.shuffle.server.ShuffleServiceModel.CommitResult;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeCommand;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeResult;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizedObservation;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizedPartition;
import org.pangrova.shuffle.server.ShuffleServiceModel.PartitionPublication;
import org.pangrova.shuffle.server.ShuffleServiceModel.PublishedPartition;
import org.pangrova.shuffle.server.ShuffleServiceModel.StoredBatch;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/** CAS each complete write window, winner or publication against one authorized MetaServer revision. */
final class MetaShuffleBatches implements ShuffleBatchStore {
    private final MetaShuffleLedger ledger;

    MetaShuffleBatches(MetaShuffleLedger ledger) {
        this.ledger = ledger;
    }

    static long recoveryAfter(byte[] batches) {
        if (batches.length == 0) return 0;
        return ShuffleInventoryCodec.decode(batches).windows.values().stream()
                .mapToLong(Window::recoveryAfter).max().orElse(0);
    }

    static ShuffleBatchInventory inventory(Snapshot selected) {
        byte[] original = selected.batches();
        if (original.length == 0) return new ShuffleBatchInventory(selected.allocation().identity().shuffleId());
        var data = ShuffleInventoryCodec.decode(original);
        data.validate(selected.allocation());
        return data;
    }

    /** Rebuild the proposed settlement using only existing grants and physical receipt transitions. */
    static void requireSettlement(Snapshot expected, byte[] updated) {
        var before = inventory(expected);
        var after = ShuffleInventoryCodec.decode(updated);
        for (var node : after.manifests) {
            if (before.manifests.contains(node)) continue;
            boolean matched = before.windows.entrySet().stream().anyMatch(entry ->
                    entry.getValue().key().equals(node) && entry.getValue().recoveryAfter() > expected.nowMs()
                            && !after.windows.containsKey(entry.getKey()));
            if (!matched) throw new SecurityException("Missing original manifest window");
            before.manifests.add(node);
        }
        boolean retiring = expected.allocation().state() == ShuffleAllocationState.CLEANING;
        before.submissions.applySettlement(after.submissions, retiring, expected.nowMs(), before.windows.keySet());
        before.windows.keySet().retainAll(after.windows.keySet());
        if (!Arrays.equals(ShuffleInventoryCodec.encode(before), updated)) {
            throw new SecurityException("Settlement cannot grant shuffle authority or change publication");
        }
    }

    private Snapshot writable(String id, TaskAttemptId attempt) {
        var selected = ledger.readProducer(id, attempt);
        var allocation = selected.allocation();
        if (allocation.state() != ShuffleAllocationState.REGISTERED) {
            throw new IllegalStateException("Shuffle is no longer writable");
        }
        ShuffleAccessControl.requireProducerAttempt(allocation, attempt, -1);
        return selected;
    }

    private static String prefix(String id, TaskAttemptId attempt) {
        return BatchIdentity.producerPrefix(id, attempt.getPartitionId(), attempt.getAttemptId());
    }

    private static long expiry(Snapshot selected) {
        long until = Math.min(selected.ownerExpiresMs(), selected.allocation().capabilityExpiresAtMs());
        if (until <= selected.nowMs()) throw new SecurityException("Shuffle authority expired");
        return until;
    }

    @Override
    public WriteGrant openWriteWindow(String id, TaskAttemptId attempt, long delay) {
        var selected = writable(id, attempt);
        var data = inventory(selected);
        data.requireAttempt(attempt);
        long until = Math.min(expiry(selected), Math.addExact(selected.nowMs(), ShuffleWriteSession.WINDOW_MILLIS));
        String reservation = reserve(selected, data, prefix(id, attempt), until, delay);
        return new WriteGrant(reservation, selected.allocation().shape().partitionCount(), until - selected.nowMs());
    }

    private String reserve(Snapshot selected, ShuffleBatchInventory data, String key, long until, long delay) {
        if (delay <= 0) throw new IllegalArgumentException("Invalid shuffle recovery delay");
        var id = UUID.randomUUID();
        if (data.windows.put(id, new Window(key, until, Math.addExact(until, delay))) != null) {
            throw new IllegalStateException("Duplicate shuffle write reservation");
        }
        ledger.commit(selected, ShuffleInventoryCodec.encode(data), false, false, until);
        return id.toString();
    }

    @Override
    public void publishWriteWindow(WriteGrant grant, String id, TaskAttemptId attempt, List<StoredBatch> page) {
        var selected = writable(id, attempt);
        var data = inventory(selected);
        var window = data.windows.remove(UUID.fromString(grant.reservation()));
        if (window == null || !window.key().equals(prefix(id, attempt))
                || grant.partitionCount() != selected.allocation().shape().partitionCount()
                || window.recoveryAfter() <= selected.nowMs()) {
            throw new SecurityException("Invalid or expired shuffle reservation");
        }
        data.accept(selected.allocation(), attempt, page);
        ledger.commit(selected, ShuffleInventoryCodec.encode(data), false, false,
                Math.min(expiry(selected), window.recoveryAfter()));
    }

    @Override
    public void settleWriteWindow(WriteGrant grant, String id, TaskAttemptId attempt) {
        var selected = ledger.readRetiring(id);
        if (selected == null) return;
        var data = inventory(selected);
        var reservation = UUID.fromString(grant.reservation());
        var window = data.windows.get(reservation);
        if (window == null) return;
        if (!window.key().equals(prefix(id, attempt)) || !data.attempts.containsKey(ShuffleBatchInventory.key(attempt))) {
            throw new SecurityException("Invalid shuffle reservation");
        }
        data.requireAttempt(attempt);
        data.windows.remove(reservation);
        ledger.settle(selected, ShuffleInventoryCodec.encode(data));
    }

    @Override
    public List<StoredBatch> readAttemptPage(String id, TaskAttemptId attempt, int output, long after, int limit) {
        if (output < 0 || after < -1 || limit <= 0) throw new IllegalArgumentException("Invalid batch cursor");
        var selected = ledger.readProducer(id, attempt);
        ShuffleAccessControl.requireProducerAttempt(selected.allocation(), attempt, output);
        var rows = inventory(selected).requireAttempt(attempt).outputs.getOrDefault(output, List.of());
        if (after >= rows.size() - 1L) return List.of();
        int first = Math.toIntExact(after + 1);
        return List.copyOf(rows.subList(first, first + Math.min(rows.size() - first, limit)));
    }

    @Override
    public CommitResult commitAttempt(CommitCommand command) {
        var selected = writable(command.shuffleId(), command.attempt());
        var data = inventory(selected);
        long bytes = 0;
        for (var summary : command.partitions()) bytes = Math.addExact(bytes, summary.totalBytes());
        long until = expiry(selected);
        if (data.commit(command)) {
            ledger.commit(selected, ShuffleInventoryCodec.encode(data), true, false, until);
        }
        return new CommitResult(command.partitions().size(), bytes, command.attempt().getFencingToken());
    }

    @Override
    public List<StoredBatch> readCommittedPage(Allocation allocation, BatchIdentity after, int limit) {
        String id = allocation.identity().shuffleId();
        if (limit <= 0 || after != null && !after.shuffleId().equals(id)) {
            throw new IllegalArgumentException("Invalid committed batch cursor");
        }
        var selected = selected(allocation);
        var data = inventory(selected);
        requireAllProducers(allocation, data);
        if (after != null) {
            var producer = data.winners.get(after.producerPartitionId());
            if (producer == null || producer.attempt.getAttemptId() != after.producerAttemptId()
                    || after.batchSequence() < 0 || after.batchSequence()
                    >= producer.outputs.getOrDefault(after.outputPartitionId(), List.of()).size()) {
                throw new SecurityException("Cursor does not belong to this winner set");
            }
        }
        return data.committed().filter(row -> after == null || ShuffleBatchInventory.ORDER.compare(row.identity(),
                after) > 0).limit(limit).toList();
    }

    private Snapshot selected(Allocation allocation) {
        var selected = ledger.read(allocation.identity().shuffleId());
        var current = selected.allocation();
        long version = current.metadataVersion();
        if (current.state() == ShuffleAllocationState.FINALIZED
                && allocation.state() == ShuffleAllocationState.REGISTERED) version--;
        if (current.state() == ShuffleAllocationState.CLEANING || version != allocation.metadataVersion()
                || !current.identity().equals(allocation.identity()) || !current.owner().equals(allocation.owner())
                || current.shape().partitionCount() != allocation.shape().partitionCount()
                || current.shape().expectedProducerCount() != allocation.shape().expectedProducerCount()
                || !MessageDigest.isEqual(current.shape().producerSetChecksum(),
                        allocation.shape().producerSetChecksum())) {
            throw new SecurityException("Shuffle allocation or winner set changed");
        }
        return selected;
    }

    private static void requireAllProducers(Allocation allocation, ShuffleBatchInventory data) {
        if (data.winners.size() != allocation.shape().expectedProducerCount()) {
            throw new IllegalStateException("Incomplete shuffle winner set");
        }
    }

    String beginManifestWrite(Allocation allocation, String key, long delay) {
        var selected = selected(allocation);
        var data = inventory(selected);
        String prefix = ShufflePartitionManifest.nodePrefix(data.shuffle);
        if (!key.startsWith(prefix) || !key.substring(prefix.length()).matches("[0-9a-f]{64}\\.bin")) {
            throw new SecurityException("Invalid shuffle manifest key");
        }
        long until = Math.min(expiry(selected), Math.addExact(selected.nowMs(), ShuffleWriteSession.WINDOW_MILLIS));
        return reserve(selected, data, key, until, delay);
    }

    void settleManifestWrite(String reservation, String id, String key) {
        settleManifest(reservation, id, key, true);
    }

    void settleRejectedManifestWrite(String reservation, String id, String key) {
        settleManifest(reservation, id, key, false);
    }

    private void settleManifest(String reservation, String id, String key, boolean confirmed) {
        var selected = ledger.readRetiring(id);
        var token = UUID.fromString(reservation);
        var data = selected == null ? null : inventory(selected);
        var window = data == null ? null : data.windows.remove(token);
        if (window == null) {
            if (confirmed) throw new SecurityException("Missing manifest reservation");
            return;
        }
        if (!key.equals(window.key()) || !key.startsWith(ShufflePartitionManifest.nodePrefix(id))) {
            throw new SecurityException("Different manifest reservation");
        }
        boolean late = selected.nowMs() >= window.recoveryAfter();
        if (confirmed && !late) data.manifests.add(key);
        ledger.settle(selected, ShuffleInventoryCodec.encode(data));
        if (confirmed && late) throw new SecurityException("Manifest reservation expired");
    }

    void settleVisibleManifestWrites(String id, List<ManifestWriteReceipt> receipts) {
        var selected = ledger.readRetiring(id);
        if (selected == null) return;
        var data = inventory(selected);
        int before = data.windows.size();
        for (var receipt : receipts) {
            var window = data.windows.get(receipt.reservationId());
            if (window != null && window.recoveryAfter() <= selected.nowMs()
                    && receipt.objectKey().startsWith(ShufflePartitionManifest.nodePrefix(id))
                    && window.key().equals(receipt.objectKey())) {
                data.windows.remove(receipt.reservationId());
            }
        }
        if (before != data.windows.size()) ledger.settle(selected, ShuffleInventoryCodec.encode(data));
    }

    FinalizeResult finalizeShuffle(FinalizeCommand command) {
        var selected = ledger.read(command.shuffleId());
        var allocation = selected.allocation();
        command.fence().requireBinding(allocation);
        if (allocation.state() == ShuffleAllocationState.FINALIZED) {
            return result(allocation, inventory(selected), command.partitions());
        }
        if (allocation.state() != ShuffleAllocationState.REGISTERED
                || allocation.metadataVersion() != command.fence().metadataVersion()
                || command.partitions().size() != allocation.shape().partitionCount()) {
            throw new IllegalStateException("Shuffle publication is incomplete or stale");
        }
        var data = inventory(selected);
        for (var requested : command.partitions()) {
            if (requested.rangeTargetBytes() != ShuffleReadRanges.TARGET_BYTES) {
                data.rangeTargets.put(requested.partition().partitionId(), requested.rangeTargetBytes());
            }
            if (!requested.nodeIds().isEmpty()) {
                data.nodes.put(requested.partition().partitionId(), requested.nodeIds());
            }
        }
        var result = result(allocation, data, command.partitions());
        ledger.commit(selected, ShuffleInventoryCodec.encode(data), true, true, expiry(selected));
        return result;
    }

    FinalizeResult observeFinalized(FinalizedObservation request) {
        var selected = ledger.readOriginal(request.original().shuffleId(), request.observingOwner());
        request.requireOriginal(selected.allocation());
        return result(selected.allocation(), inventory(selected), List.of());
    }

    PublishedPartition published(Allocation allocation, int output) {
        return published(selected(allocation), output);
    }

    PublishedPartition published(Snapshot snapshot, int output) {
        var allocation = snapshot.allocation();
        if (allocation.state() != ShuffleAllocationState.FINALIZED
                || output < 0 || output >= allocation.shape().partitionCount()) {
            throw new IllegalStateException("Shuffle output is not published");
        }
        var data = inventory(snapshot);
        requireAllProducers(allocation, data);
        return new PublishedPartition(allocation.identity().planEpoch(), allocation.shape().expectedProducerCount(),
                allocation.shape().producerSetChecksum(), data.partition(output));
    }

    private static FinalizeResult result(Allocation allocation, ShuffleBatchInventory data,
            List<PartitionPublication> requested) {
        requireAllProducers(allocation, data);
        var shape = allocation.shape();
        if (!requested.isEmpty() && requested.size() != shape.partitionCount()) {
            throw new IllegalStateException("Missing shuffle partition");
        }
        var partitions = new ArrayList<FinalizedPartition>();
        long bytes = 0;
        long rows = 0;
        for (int i = 0; i < shape.partitionCount(); i++) {
            var expected = data.partition(i);
            if (!requested.isEmpty()) requireExact(expected, requested.get(i));
            var partition = expected.partition();
            bytes = Math.addExact(bytes, partition.totalBytes());
            rows = Math.addExact(rows, partition.totalRows());
            partitions.add(partition);
        }
        return new FinalizeResult(shape.expectedProducerCount(), shape.producerSetChecksum(), partitions, bytes, rows);
    }

    private static void requireExact(PartitionPublication expected, PartitionPublication supplied) {
        var left = expected.partition();
        var right = supplied.partition();
        if (left.partitionId() != right.partitionId() || left.totalBytes() != right.totalBytes()
                || left.totalRows() != right.totalRows() || left.committedLastSequence() != right.committedLastSequence()
                || !MessageDigest.isEqual(left.checksum(), right.checksum())
                || expected.rangeTargetBytes() != supplied.rangeTargetBytes()
                || !expected.nodeIds().equals(supplied.nodeIds())
                || !left.readRanges().equals(right.readRanges())
                || !MessageDigest.isEqual(expected.manifestRoot(), supplied.manifestRoot())) {
            throw new IllegalStateException("Manifest does not reproduce the elected shuffle batches");
        }
    }
}
