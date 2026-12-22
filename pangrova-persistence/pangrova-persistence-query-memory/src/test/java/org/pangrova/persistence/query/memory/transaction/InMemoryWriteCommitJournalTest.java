package org.pangrova.persistence.query.memory.transaction;

import org.pangrova.persistence.query.api.enums.WriteCommitState;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryWriteCommitJournalTest {
    @Test
    void confirmedAbortCannotBecomeCommitted() {
        var journal = new InMemoryWriteCommitJournal();
        var intent = intent();
        journal.recordIntent(intent);
        journal.markAborted(intent.queryId(), intent.commitFingerprint());
        assertThatThrownBy(() -> journal.markCommitted(intent.queryId())).isInstanceOf(IllegalStateException.class);
        assertThat(journal.getEntry(intent.queryId())).get()
                .extracting(WriteCommitEntry::state).isEqualTo(WriteCommitState.ABORTED);
    }

    @Test
    void admissionRequiresAPendingIntent() {
        var journal = new InMemoryWriteCommitJournal();
        var intent = intent();
        for (var state : List.of(WriteCommitState.COMMITTED, WriteCommitState.ABORTED)) {
            assertThatThrownBy(() -> journal.recordIntent(intent.withState(state, 2)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(journal.getEntry(intent.queryId())).isEmpty();
    }

    @Test
    void repeatedCommitKeepsItsFirstTerminalObservation() {
        var journal = new InMemoryWriteCommitJournal();
        var intent = intent();
        journal.recordIntent(intent);
        journal.markCommitted(intent.queryId());
        var committed = journal.getEntry(intent.queryId()).orElseThrow();
        journal.markCommitted(intent.queryId());
        assertThat(journal.getEntry(intent.queryId())).containsSame(committed);
    }

    @Test
    void cdcSourceIdentitySurvivesTheJournalLifecycle() {
        var journal = new InMemoryWriteCommitJournal();
        var cdc = new CdcSourceCommitIdentity("stream-orders", "epoch-1",
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 20)), Optional.empty(), Optional.empty(), Optional.empty());
        var intent = intent(cdc);
        journal.recordIntent(intent);
        assertThat(journal.findCommittedCdcCheckpoint(intent.tenantId(), cdc.streamId(), cdc.sourceEpoch())).isEmpty();

        assertThat(journal.getEntry(intent.queryId())).get()
                .extracting(WriteCommitEntry::cdcSource).isEqualTo(cdc);
        journal.markCommitted(intent.queryId());
        assertThat(journal.getEntry(intent.queryId())).get()
                .extracting(WriteCommitEntry::cdcSource).isEqualTo(cdc);
        journal.acknowledgeNoDeferredWork(intent.commitFingerprint());
        journal.purge(intent.queryId());
        assertThat(journal.getEntry(intent.queryId())).isEmpty();
        assertThat(journal.getReceipt(intent.queryId()).orElseThrow().cdcSource()).isEqualTo(cdc);
        assertThat(journal.findCommittedCdcCheckpoint(intent.tenantId(), cdc.streamId(), cdc.sourceEpoch()))
                .isEqualTo(journal.findCdcCheckpoint(intent.tenantId(), cdc.streamId(), cdc.sourceEpoch()));
        assertThat(journal.findCdcCheckpoint(intent.tenantId(), cdc.streamId(), cdc.sourceEpoch()))
                .get().satisfies(checkpoint -> {
                    assertThat(checkpoint.state()).isEqualTo(WriteCommitState.COMMITTED);
                    assertThat(checkpoint.cdcSource()).isEqualTo(cdc);
                });
    }

    @Test
    void replayOfAnEarlierCommitCannotRewindTheStreamHead() {
        var journal = new InMemoryWriteCommitJournal();
        var cdc = new CdcSourceCommitIdentity("orders", "epoch-1",
                List.of(new CdcSourceCommitIdentity.OffsetRange("source", 0, 10, 20)),
                Optional.empty(), Optional.empty(), Optional.empty());
        var first = intent("z-first", cdc);
        var next = intent("a-next", cdc);
        journal.recordIntent(first);
        journal.recordIntent(next);
        journal.markCommitted(first.queryId());
        journal.recordTerminalOutcome(next, 0, WriteCommitState.COMMITTED);
        journal.markCommitted(first.queryId());
        assertThat(journal.findCommittedCdcCheckpoint("tenant", "orders", "epoch-1").orElseThrow().queryId())
                .isEqualTo(next.queryId());
        assertThat(journal.findCommittedCdcCheckpoint("tenant", "orders", "epoch-2")).isEmpty();
        assertThat(journal.committedCdcRange("tenant", "orders", "epoch-1", Optional.empty(), next.queryId()))
                .extracting(receipt -> receipt.queryId()).containsExactly(first.queryId(), next.queryId());
        assertThat(journal.committedCdcRange("tenant", "orders", "epoch-1", Optional.of(next.queryId()),
                first.queryId())).isEmpty();
        assertThat(journal.committedCdcRange("other", "orders", "epoch-1", Optional.empty(), next.queryId()))
                .isEmpty();
    }

    @Test
    void committedEventHeadIncludesControlsForVerificationWithoutMovingTheAckFrontier() throws Exception {
        var journal = new InMemoryWriteCommitJournal();
        for (int i = 0; i < 5; i++) {
            boolean data = i == 1 || i == 4;
            var range = new CdcSourceCommitIdentity.OffsetRange("source", 0, i, i + 1);
            var observed = new CdcCommitEventTimeEvidence("debezium-json", List.of(
                    new CdcCommitEventTimeEvidence.RangeEvidence(range, 1, data ? 0 : 1, data ? 1 : 0,
                            data ? 1 : 0, Optional.empty(), Optional.empty())));
            var source = new CdcSourceCommitIdentity("orders", "orders-v1", List.of(range), Optional.of(observed),
                    Optional.empty(), Optional.of(new org.pangrova.common.cdc.CdcSourceIncarnation("kafka", "origin")));
            var current = intent("b-" + i, source);
            journal.recordIntent(current);
            journal.markCommitted(current.queryId());
            var head = journal.committedCdcEventHead("tenant", "orders", "orders-v1");
            assertThat(journal.findCommittedCdcCheckpoint("tenant", "orders", "orders-v1").orElseThrow().queryId())
                    .isEqualTo(current.queryId());
            if (i == 0) assertThat(head).isEmpty();
            if (i == 3) {
                assertThat(head).extracting(entry -> entry.queryId()).containsExactly("b-1", "b-2", "b-3");
                assertThat(head).extracting(entry -> entry.provenEmptyEvents()).containsExactly(false, true, true);
            }
            if (i == 4) assertThat(head).extracting(entry -> entry.queryId()).containsExactly("b-4");
        }
        assertThat(journal.committedCdcEventHead("other", "orders", "orders-v1")).isEmpty();
        assertThat(journal.committedCdcEventHead("tenant", "orders", "orders-v2")).isEmpty();
    }

    @Test
    void committedRangeRejectsOverBudgetBeforeReturningAnySubset() {
        var journal = new InMemoryWriteCommitJournal();
        for (int i = 0; i <= 64; i++) {
            var cdc = new CdcSourceCommitIdentity("orders", "epoch-1",
                    List.of(new CdcSourceCommitIdentity.OffsetRange("source", 0, i, i + 1)),
                    Optional.empty(), Optional.empty(), Optional.empty());
            var current = intent("batch-" + i, cdc);
            journal.recordIntent(current);
            journal.markCommitted(current.queryId());
        }
        assertThatThrownBy(() -> journal.committedCdcRange("tenant", "orders", "epoch-1",
                Optional.empty(), "batch-64")).isInstanceOf(IllegalArgumentException.class);
        assertThat(journal.committedCdcRange("tenant", "orders", "epoch-1", Optional.of("batch-1"), "batch-64"))
                .hasSize(64);
        assertThat(journal.committedCdcRange("tenant", "orders", "epoch-1", Optional.of("absent"), "batch-64"))
                .isEmpty();
    }

    @Test
    void independentInstancesDoNotShareCommittedState() {
        var first = new InMemoryWriteCommitJournal();
        var second = new InMemoryWriteCommitJournal();
        var intent = intent();
        first.recordIntent(intent);
        first.markCommitted(intent.queryId());
        assertThat(second.getEntry(intent.queryId())).isEmpty();
    }

    private static WriteCommitEntry intent() {
        return intent(null);
    }

    private static WriteCommitEntry intent(CdcSourceCommitIdentity cdcSource) {
        return intent("query", cdcSource);
    }

    private static WriteCommitEntry intent(String queryId, CdcSourceCommitIdentity cdcSource) {
        var table = new QualifiedTableName("catalog", "schema", "table");
        var declaration = new WriteDeclarationSnapshot(table, "0".repeat(64), "0".repeat(64), false);
        // Storage-only test: opaque receipt bytes are fingerprinted, never used as permission to execute.
        var receipt = new WriteAuthorizationReceipt(new byte[] {1}, declaration);
        var binding = new byte[] {2};
        List<byte[]> fragments = List.of(new byte[] {3});
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                queryId, "tenant", "catalog", "schema.table", "INSERT", -1, binding,
                "principal", receipt, null, cdcSource), fragments);
        return new WriteCommitEntry(queryId, "catalog", "schema.table", WriteCommitState.PENDING,
                1, fragments, "INSERT", fingerprint, "tenant", "principal", receipt, -1, binding,
                fingerprint, null, null, 0, null, null, cdcSource);
    }
}
