package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.QueryJournalIntentCodec.WriteFields;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaWriteFrameTest {
    @Test
    void exactFrameReinstatesEveryFragmentBindingAndAuthority() throws IOException {
        var entry = original();
        var event = event(entry, 3);
        byte[] bytes = MetaWriteFrame.redo(event, entry);
        var recovered = MetaWriteFrame.readRedo(event, bytes);
        assertThat(recovered).usingRecursiveComparison().isEqualTo(entry);
        assertThat(MetaWriteFrame.redo(event, recovered)).containsExactly(bytes);
    }

    @Test
    void reopeningRequiresTheOriginalRedoEventLengthDigestAndFullWriteFrame() throws IOException {
        var entry=original();
        var exact=event(entry,3);
        var raw=MetaWriteFrame.redo(exact,entry);
        var revision=new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                "33".repeat(32),"journal/original-redo","original-version",raw.length);
        var ref=new org.pangrova.metastore.client.TransferObject(revision,org.pangrova.common.crypto.Sha256Digests.sha256Hex(raw));
        MetaWriteFrame.requireRecordedRedo(exact,MetaWriteFrame.readRedo(exact,raw),ref);
        var changed=new WriteFields(exact.owner(),UUID.randomUUID(),exact.acceptanceSha256(),exact.commitFingerprint(),Optional.empty());
        assertThatThrownBy(()->MetaWriteFrame.requireRecordedRedo(changed,entry,ref)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(()->MetaWriteFrame.requireRecordedRedo(exact,entry,new org.pangrova.metastore.client.TransferObject(
                revision,"44".repeat(32)))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(()->MetaWriteFrame.requireRecordedRedo(exact,entry,new org.pangrova.metastore.client.TransferObject(
                new org.pangrova.common.file.ExactObjectRevision(revision.provider(),revision.scopeSha256(),revision.objectKey(),
                        revision.versionId(),raw.length+1),ref.contentSha256()))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(()->MetaWriteFrame.requireRecordedRedo(exact,entry.withState(WriteCommitState.PENDING,2),ref))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void replacementGrantAlteredFragmentAndTruncationAreNotOriginals() {
        var entry = original();
        var event = event(entry, 3);
        byte[] bytes = MetaWriteFrame.redo(event, entry);
        assertThatThrownBy(() -> MetaWriteFrame.readRedo(event(entry, 4), bytes))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> MetaWriteFrame.readRedo(event, Arrays.copyOf(bytes, bytes.length - 1)))
                .isInstanceOf(IOException.class);
        bytes[bytes.length - 1] ^= 1;
        assertThatThrownBy(() -> MetaWriteFrame.readRedo(event, bytes))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("commitFingerprint");
    }

    @Test
    void onlyTheSameGrantCanExtendTheAuthenticatedWritersDeadline() {
        var acquired = Instant.ofEpochSecond(1);
        var deadline = Instant.ofEpochSecond(200);
        var admitted = new ExecutionAnchor("run", "coordinator", "process", 3, acquired, deadline);
        assertThat(MetaExecutionGrants.sameOrRenewed(admitted, admitted)).isTrue();
        assertThat(MetaExecutionGrants.sameOrRenewed(admitted,
                new ExecutionAnchor("run", "coordinator", "process", 3, acquired, deadline.plusSeconds(1)))).isTrue();
        assertThat(MetaExecutionGrants.sameOrRenewed(admitted,
                new ExecutionAnchor("run", "coordinator", "process", 3, acquired, deadline.minusSeconds(1)))).isFalse();
        assertThat(MetaExecutionGrants.sameOrRenewed(admitted,
                new ExecutionAnchor("run", "coordinator", "another", 3, acquired, deadline))).isFalse();
        assertThat(MetaExecutionGrants.sameOrRenewed(admitted,
                new ExecutionAnchor("run", "coordinator", "process", 3, acquired.plusNanos(1), deadline))).isFalse();
        assertThat(MetaExecutionGrants.sameOrRenewed(admitted,
                new ExecutionAnchor("run", "coordinator", "process", 4, acquired, deadline))).isFalse();
    }

    private static WriteFields event(WriteCommitEntry entry, int fence) {
        var anchor = new ExecutionAnchor("run", "coordinator", "process", fence,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200));
        return new WriteFields(new DdlOwner(anchor, "03".repeat(32), 1), new UUID(1, 1), "04".repeat(32),
                entry.commitFingerprint(), Optional.empty());
    }

    @Test
    void acceptedInsertRedoSurvivesMetaRecoveryAndRejectsCrossModeOrFenceChanges() throws IOException {
        var entry = original("INSERT");
        var event = event(entry, 3);
        byte[] bytes = MetaWriteFrame.redo(event, entry);
        var recovered = MetaWriteFrame.readRedo(event, bytes);
        assertThat(recovered).usingRecursiveComparison().isEqualTo(entry);
        assertThat(recovered.writeMode()).isEqualTo("INSERT");
        assertThat(MetaWriteFrame.redo(event, recovered)).containsExactly(bytes);
        var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                "33".repeat(32), "journal/original-insert-redo", "original-version", bytes.length);
        var ref = new org.pangrova.metastore.client.TransferObject(revision,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes));
        MetaWriteFrame.requireRecordedRedo(event, recovered, ref);
        assertThatThrownBy(() -> MetaWriteFrame.readRedo(event(original("APPEND"), 3), bytes))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> MetaWriteFrame.readRedo(event(entry, 4), bytes))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> MetaWriteFrame.requireRecordedRedo(event(entry, 4), recovered, ref))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaWriteFrame.requireRecordedRedo(event, recovered,
                new org.pangrova.metastore.client.TransferObject(revision, "44".repeat(32))))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaWriteFrame.redo(event, entry.withState(WriteCommitState.COMMITTED, 2)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cdcRedoRetainsPhysicalIntervalsAndTheExactOriginalTerm() throws IOException {
        var interval = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 5);
        var row = new CdcCommitEventTimeEvidence.RangeEvidence(interval, 3, 1, 2, 0,
                Optional.of(Instant.ofEpochSecond(10)), Optional.of(Instant.ofEpochSecond(15, 123)));
        var source = new CdcSourceCommitIdentity("orders", "stream:01234567-89ab-cdef-0123-456789abcdef",
                List.of(interval), Optional.of(new CdcCommitEventTimeEvidence("debezium", List.of(row))),
                Optional.empty(), Optional.of(new CdcSourceIncarnation("kafka", "cluster/topic")),
                Optional.of(new CdcSourceCommitIdentity.PublicationFence(4, 9)));
        var entry = original(source);
        var event = event(entry, 3);
        var recovered = MetaWriteFrame.readRedo(event, MetaWriteFrame.redo(event, entry));
        assertThat(recovered.cdcSource()).isEqualTo(source);
        var proof = MetaWriteJournal.evidence(recovered).orElseThrow();
        assertThat(recovered.commitFingerprint()).isEqualTo(
                "fe6dcfbce02bc8f2366ead89aec245c97913151a3fce2495fdcc81b72b2e4663");
        assertThat(proof.streamEpoch()).isEqualTo(4);
        assertThat(proof.maintenanceTerm()).isEqualTo(9);
        assertThat(recovered.commitFingerprint()).isEqualTo(entry.commitFingerprint());
        var moved = new CdcSourceCommitIdentity(source.streamId(), source.sourceEpoch(), source.ranges(),
                source.eventTimeEvidence(), source.watermarkPolicy(), source.physicalSource(),
                Optional.of(new CdcSourceCommitIdentity.PublicationFence(4, 10)));
        assertThat(original(moved).commitFingerprint()).isNotEqualTo(entry.commitFingerprint());
    }

    private static WriteCommitEntry original() {
        return original(null, "APPEND");
    }

    private static WriteCommitEntry original(CdcSourceCommitIdentity source) {
        return original(source, "APPEND");
    }

    private static WriteCommitEntry original(String writeMode) {
        return original(null, writeMode);
    }

    private static WriteCommitEntry original(CdcSourceCommitIdentity source, String writeMode) {
        byte[] binding = {2};
        var receipt = new WriteAuthorizationReceipt(new byte[]{1}, new WriteDeclarationSnapshot(
                new QualifiedTableName("lake", "sales", "orders"), "01".repeat(32), "02".repeat(32), false));
        var fragments = List.of(new byte[]{3}, new byte[]{4, 5});
        var key = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent("run", "tenant-a", "lake",
                "sales.orders", writeMode, 10L, binding, "alice", receipt, null, source), fragments);
        return new WriteCommitEntry("run", "lake", "sales.orders", WriteCommitState.PENDING, 1L,
                fragments, writeMode, key, "tenant-a", "alice", receipt, 10L, binding, key,
                "coordinator", "process", 3L, null, null, source);
    }
}
