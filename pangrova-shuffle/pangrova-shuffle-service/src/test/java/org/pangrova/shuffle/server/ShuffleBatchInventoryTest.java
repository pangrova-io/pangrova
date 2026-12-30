package org.pangrova.shuffle.server;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.shuffle.codec.ShufflePartitionManifestChecksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import org.pangrova.shuffle.server.ShuffleServiceModel.AllocationIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.AllocationShape;
import org.pangrova.shuffle.server.ShuffleServiceModel.BatchIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.CommitCommand;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeCommand;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeFence;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizedObservation;
import org.pangrova.shuffle.server.ShuffleServiceModel.PartitionExpectation;
import org.pangrova.shuffle.server.ShuffleServiceModel.StoredBatch;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ShuffleBatchInventoryTest {
    private static final String ID = "shuffle1";
    private static final ExecutionOwnerIdentity OWNER = ExecutionOwnerIdentity.newBuilder()
            .setOwnerId("host").setOwnerIncarnation("boot").setFencingToken(5).build();
    private static final Allocation ALLOCATION = new Allocation(new AllocationIdentity(ID, "q", 1, 2), OWNER,
            new AllocationShape(2, 2, new byte[32]), 100, 200, 1, ShuffleAllocationState.REGISTERED);

    private static TaskAttemptId attempt(int producer, int retry, long fence) {
        return TaskAttemptId.newBuilder().setQueryOrJobId("q").setStageId(1).setPlanEpoch(2).setPartitionId(producer)
                .setAttemptId(retry).setFencingToken(fence).setControlEpoch(3).setTaskId("t-" + producer)
                .setExecutionOwner(OWNER).setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("12345678-1234-4234-9234-123456789000")
                        .setIncarnationId("12345678-1234-4234-9234-123456789001")).build();
    }

    private static StoredBatch row(TaskAttemptId attempt, int output, long sequence) {
        var id = new BatchIdentity(ID, attempt.getPartitionId(), attempt.getAttemptId(), output, sequence);
        return new StoredBatch(id, attempt, id.objectKey(), 31, 2, new byte[32]);
    }

    private static CommitCommand commit(StoredBatch batch) {
        var digest = ShufflePartitionManifestChecksum.accumulator().add(0, batch.sizeBytes(),
                batch.rowCount(), batch.checksum()).finishNonEmpty();
        var summary = new PartitionExpectation(batch.identity().outputPartitionId(), 0, 31, 1, 2, digest);
        return new CommitCommand(ID, batch.producerAttempt(), List.of(summary));
    }

    @Test
    void originalAndHigherFencedWinnerSurviveRecoveryInPartitionOrder() {
        var first = attempt(0, 0, 4);
        var second = attempt(1, 1, 6);
        var data = new ShuffleBatchInventory(ID);
        var a = row(first, 1, 0);
        var b = row(second, 0, 0);
        data.accept(ALLOCATION, first, List.of(a));
        data.accept(ALLOCATION, second, List.of(b));
        assertThat(data.commit(commit(a))).isTrue();
        assertThat(data.commit(commit(a))).isFalse();
        assertThat(data.commit(commit(b))).isTrue();
        data.accept(ALLOCATION, first, List.of(a));
        assertThatThrownBy(() -> data.accept(ALLOCATION, first, List.of(row(first, 1, 1))))
                .isInstanceOf(SecurityException.class);
        var reservation = UUID.randomUUID();
        data.windows.put(reservation, new ShuffleBatchInventory.Window("prefix", 5, 7));
        var bytes = ShuffleInventoryCodec.encode(data);
        var loaded = ShuffleInventoryCodec.decode(bytes);
        loaded.validate(ALLOCATION);
        assertThat(loaded.windows).isEqualTo(data.windows);
        assertThat(loaded.committed().map(StoredBatch::identity)).containsExactly(b.identity(), a.identity());
        assertThat(loaded.partition(0).manifestRoot()).isEqualTo(data.partition(0).manifestRoot());
        var next = attempt(0, 1, 5);
        var c = row(next, 0, 0);
        loaded.accept(ALLOCATION, next, List.of(c));
        assertThat(loaded.commit(commit(c))).isTrue();
        assertThatThrownBy(() -> loaded.commit(commit(a))).isInstanceOf(SecurityException.class);
        assertThat(loaded.committed().map(StoredBatch::identity)).containsExactly(c.identity(), b.identity());
        assertThat(loaded.partition(1).partition().committedLastSequence()).isEqualTo(-1);
    }

    @Test
    void replayConflictsAndGapsCannotReplacePublishedBytes() {
        var producer = attempt(0, 0, 5);
        var data = new ShuffleBatchInventory(ID);
        var original = row(producer, 0, 0);
        data.accept(ALLOCATION, producer, List.of(original));
        byte[] before = ShuffleInventoryCodec.encode(data);
        var conflict = new StoredBatch(original.identity(), producer, original.objectKey(), 34, 2, new byte[32]);
        assertThatThrownBy(() -> data.accept(ALLOCATION, producer, List.of(conflict)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> data.accept(ALLOCATION, producer, List.of(row(producer, 0, 2))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> data.requireAttempt(producer.toBuilder().setTaskId("foreign").build()))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> data.commit(new CommitCommand(ID, producer, List.of())))
                .isInstanceOf(IllegalStateException.class);
        assertThat(ShuffleInventoryCodec.encode(data)).isEqualTo(before);
        assertThatThrownBy(() -> ShuffleInventoryCodec.decode(Arrays.copyOf(before, before.length - 1)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> ShuffleInventoryCodec.decode(Arrays.copyOf(before, before.length + 1)))
                .isInstanceOf(IllegalStateException.class);
    }
    @Test
    void completeWindowAndManifestPublishAgainstTheSelectedCut() {
        var ledger = new ShuffleLedgerFixture(ALLOCATION, 5, 100);
        var batches = new MetaShuffleBatches(ledger);
        var first = attempt(0, 0, 1);
        var second = attempt(1, 0, 3);
        var row = row(first, 1, 0);
        assertThatThrownBy(() -> batches.openWriteWindow(ID, first, 11)).isInstanceOf(SecurityException.class);
        ledger.authorize(first);
        ledger.authorize(second);
        var grant = batches.openWriteWindow(ID, first, 11);
        assertThat(grant.protectedForMillis()).isEqualTo(95);
        assertThat(MetaShuffleBatches.recoveryAfter(ledger.read(ID).batches())).isEqualTo(111);
        assertThatThrownBy(() -> batches.publishWriteWindow(grant, ID, first, List.of(row, row(first, 1, 2))))
                .isInstanceOf(IllegalStateException.class);
        assertThat(batches.readAttemptPage(ID, first, 1, -1, 10)).isEmpty();
        batches.publishWriteWindow(grant, ID, first, List.of(row));
        assertThat(MetaShuffleBatches.recoveryAfter(ledger.read(ID).batches())).isZero();
        assertThatThrownBy(() -> batches.publishWriteWindow(grant, ID, first, List.of(row)))
                .isInstanceOf(SecurityException.class);
        batches.commitAttempt(commit(row));
        var stale = ledger.read(ID).allocation();
        assertThatThrownBy(() -> batches.readCommittedPage(stale, null, 1)).isInstanceOf(IllegalStateException.class);
        batches.commitAttempt(new CommitCommand(ID, second, List.of()));
        var allocation = ledger.read(ID).allocation();
        assertThatThrownBy(() -> batches.readCommittedPage(stale, null, 1)).isInstanceOf(SecurityException.class);
        assertThat(batches.readCommittedPage(allocation, null, 1)).extracting(StoredBatch::identity)
                .containsExactly(row.identity());
        assertThat(batches.readCommittedPage(allocation, row.identity(), 1)).isEmpty();
        var writer = new ShufflePartitionManifest.Writer((digest, data) -> { throw new AssertionError(); });
        var empty = writer.finish(0);
        writer = new ShufflePartitionManifest.Writer((digest, data) -> { throw new AssertionError(); });
        writer.add(row);
        var published = writer.finish(1);
        var fence = new FinalizeFence(2, OWNER, 2, new byte[32], allocation.metadataVersion());
        assertThatThrownBy(() -> batches.finalizeShuffle(new FinalizeCommand(ID, fence, List.of(published, empty))))
                .isInstanceOf(IllegalStateException.class);
        var done = batches.finalizeShuffle(new FinalizeCommand(ID, fence, List.of(empty, published)));
        assertThat(done.totalBytes()).isEqualTo(31);
        assertThat(done.totalRows()).isEqualTo(2);
        var reopened = new MetaShuffleBatches(ledger);
        var current = ledger.read(ID).allocation();
        assertThat(current.state()).isEqualTo(ShuffleAllocationState.FINALIZED);
        assertThat(reopened.published(current, 1).publication().manifestRoot()).isEqualTo(published.manifestRoot());
        var successor = OWNER.toBuilder().setFencingToken(9).setOwnerIncarnation("replacement").build();
        var observation = new FinalizedObservation(current.identity(), current.shape(), OWNER, successor);
        assertThat(reopened.observeFinalized(observation).totalRows()).isEqualTo(2);
        assertThatThrownBy(() -> reopened.openWriteWindow(ID, second, 11)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void ownerLossAndConcurrentChangesRejectTheEntireWindowWithoutClearingAnotherReservation() {
        var ledger = new ShuffleLedgerFixture(ALLOCATION, 5, 100);
        var batches = new MetaShuffleBatches(ledger);
        var first = attempt(0, 0, 1);
        ledger.authorize(first);
        var window = batches.openWriteWindow(ID, first, 11);
        var row = row(first, 1, 0);
        ledger.beforeCommit(() -> batches.openWriteWindow(ID, first, 22));
        assertThatThrownBy(() -> batches.publishWriteWindow(window, ID, first, List.of(row)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(batches.readAttemptPage(ID, first, 1, -1, 10)).isEmpty();
        ledger.beforeCommit(ledger::revoke);
        assertThatThrownBy(() -> batches.publishWriteWindow(window, ID, first, List.of(row)))
                .isInstanceOf(SecurityException.class);
        batches.settleWriteWindow(window, ID, first);
        var retained = ShuffleInventoryCodec.decode(ledger.readRetiring(ID).batches());
        assertThat(retained.windows).hasSize(1);
        assertThat(retained.requireAttempt(first).outputs).isEmpty();
    }

    @Test
    void lostOwnerCanOnlyRetireAnExistingReservationWithoutPublishingAnything() {
        var ledger = new ShuffleLedgerFixture(ALLOCATION, 5, 100);
        var batches = new MetaShuffleBatches(ledger);
        var first = attempt(0, 0, 1);
        ledger.authorize(first);
        var grant = batches.openWriteWindow(ID, first, 11);
        var original = ledger.read(ID);
        ledger.revoke();
        var changed = MetaShuffleBatches.inventory(original);
        changed.requireAttempt(first).outputs.put(0, List.of(row(first, 0, 0)));
        changed.windows.clear();
        var forged = ShuffleInventoryCodec.encode(changed);
        assertThatThrownBy(() -> ledger.settle(original, forged))
                .isInstanceOf(SecurityException.class);
        assertThat(ledger.readRetiring(ID).batches()).isEqualTo(original.batches());
        batches.settleWriteWindow(grant, ID, first);
        var retired = MetaShuffleBatches.inventory(ledger.readRetiring(ID));
        assertThat(retired.windows).isEmpty();
        assertThat(retired.requireAttempt(first).outputs).isEmpty();
    }

    @Test
    void pagedManifestReusesAcknowledgedRandomNodeIdentityAcrossRestart() {
        var attempt = attempt(0, 0, 1);
        var data = new ShuffleBatchInventory(ID);
        var writer = new ShufflePartitionManifest.Writer((digest, bytes) ->
                data.manifests.add(ShufflePartitionManifest.objectKey(ID, digest)));
        for (int i = 0; i <= ShufflePartitionManifest.INLINE_BATCHES; i++) {
            var row = row(attempt, 0, i);
            writer.add(row);
            data.accept(ALLOCATION, attempt, List.of(row));
        }
        data.winners.put(0, data.requireAttempt(attempt));
        var publication = writer.finish(0);
        assertThat(publication.nodeIds()).isNotEmpty();
        assertThatThrownBy(() -> data.partition(0)).isInstanceOf(IllegalStateException.class);
        data.nodes.put(0, publication.nodeIds());
        var reopened = ShuffleInventoryCodec.decode(ShuffleInventoryCodec.encode(data));
        assertThat(reopened.partition(0).manifestRoot()).isEqualTo(publication.manifestRoot());
        reopened.nodes.put(0, List.of(UUID.randomUUID()));
        assertThatThrownBy(() -> reopened.partition(0)).isInstanceOf(IllegalStateException.class);
    }
}
