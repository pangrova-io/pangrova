package org.pangrova.coordinator.streaming;

import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.util.Objects;

/**
 * Orders durable CDC publication and source acknowledgement.
 *
 * <p>The journal intent is written before the connector commit. The source
 * offset is acknowledged only after the journal records COMMITTED. A retry
 * after an ambiguous publication reuses the same immutable fingerprint rather
 * than minting another intent.</p>
 */
public final class CdcWriteCommitCoordinator {

    /** Publishes the exact journaled fragments through the connector authority. */
    @FunctionalInterface
    public interface Publisher {
        void publish(WriteCommitEntry intent);
    }

    /** Acknowledges the exact admitted source interval after publication proof. */
    @FunctionalInterface
    public interface OffsetAcker {
        void acknowledge(CdcSourceCommitIdentity source, String commitFingerprint);
    }

    private final WriteCommitJournal journal;
    private final Publisher publisher;
    private final OffsetAcker offsetAcker;

    public CdcWriteCommitCoordinator(
            WriteCommitJournal journal, Publisher publisher, OffsetAcker offsetAcker) {
        this.journal = Objects.requireNonNull(journal, "journal");
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.offsetAcker = Objects.requireNonNull(offsetAcker, "offsetAcker");
    }

    /** Commits one immutable CDC intent and acknowledges its source only after proof. */
    public void commit(WriteCommitEntry intent) {
        Objects.requireNonNull(intent, "intent");
        CdcSourceCommitIdentity source = Objects.requireNonNull(
                intent.cdcSource(), "CDC commit requires its exact source identity");
        if (journal.recordIntent(intent) != WriteCommitState.COMMITTED) {
            publisher.publish(intent);
            if (!journal.recordTerminalOutcome(intent, intent.executionFencingToken(), WriteCommitState.COMMITTED)) {
                throw new IllegalStateException(
                        "Lost execution anchor while publishing CDC intent: " + intent.queryId());
            }
        }
        acknowledgeNoDeferredWork(journal, intent);
        offsetAcker.acknowledge(source, intent.commitFingerprint());
    }

    /**
     * Completes the same post-publication no-work step for an interrupted source acknowledgement.
     * Only the retained exact committed declaration can establish absence of generated work.
     * A compact receipt without its retired redo requires no additional outbox action.
     */
    public static void reconcileNoDeferredWork(WriteCommitJournal journal, CdcWriteCheckpoint checkpoint) {
        if (checkpoint.state() != WriteCommitState.COMMITTED) {
            throw new IllegalArgumentException("CDC deferred-work reconciliation requires a committed checkpoint");
        }
        journal.getEntry(checkpoint.queryId()).ifPresent(entry -> {
            if (entry.state() != WriteCommitState.COMMITTED
                    || !entry.commitFingerprint().equals(checkpoint.commitFingerprint())
                    || !Objects.equals(entry.cdcSource(), checkpoint.cdcSource())) {
                throw new IllegalStateException("CDC deferred-work declaration differs from its committed checkpoint");
            }
            acknowledgeNoDeferredWork(journal, entry);
        });
    }

    private static void acknowledgeNoDeferredWork(WriteCommitJournal journal, WriteCommitEntry intent) {
        if (intent.authorizationReceipt().declaration().hasGeneratedColumns()) {
            return;
        }
        try {
            journal.acknowledgeNoDeferredWork(intent.commitFingerprint());
        } catch (IllegalStateException absentRedo) {
            // An exact replay can outlive the original acknowledged redo. Never infer
            // retirement from a write failure or accept a different compact receipt.
            if (journal.getEntry(intent.queryId()).isPresent() || journal.getReceipt(intent.queryId()).filter(receipt ->
                    receipt.state() == WriteCommitState.COMMITTED
                            && receipt.commitFingerprint().equals(intent.commitFingerprint())
                            && Objects.equals(receipt.cdcSource(), intent.cdcSource())).isEmpty()) {
                throw absentRedo;
            }
        }
    }
}
