package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;
import org.pangrova.coordinator.query.task.ManagedWriteJournal;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalIntentCodec.WriteFields;
import org.pangrova.metastore.client.WriteQualityRules;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Exact redo before connector work, exact proposal before the only catalog CAS. */
final class MetaWriteJournal implements ManagedWriteJournal {
    private final MetaQueryJournalPublisher journal;

    MetaWriteJournal(MetaQueryJournalPublisher journal) {
        this.journal = Objects.requireNonNull(journal);
    }

    @Override
    public Selected recordIntent(WriteCommitEntry entry, Publication publication) {
        if (!(publication instanceof MetaWriteQualityGate.Authorization authorization)
                || entry.state() != WriteCommitState.PENDING || entry.copyFile() != null
                || entry.cdcSource() != null || entry.publication() != null) {
            throw new SecurityException("Expected an original guarded table write");
        }
        var original = authorization.permit().original();
        var owner = original.owner().anchor();
        if (!owner.ownerId().equals(entry.ownerId()) || !owner.ownerIncarnation().equals(entry.ownerIncarnation())
                || owner.fencingToken() != entry.executionFencingToken()) {
            throw new SecurityException("Write intent differs from the original execution owner");
        }
        authorization.requireCommit(entry.commitContext());
        var event = event(original, Optional.empty());
        journal.publishWrite(event, MetaWriteFrame.redo(event, entry));
        return new Selected(authorization);
    }

    private static WriteFields event(WriteQualityRules.Original original, Optional<String> proposal) {
        return new WriteFields(original.owner(), UUID.randomUUID(), original.acceptanceSha256(),
                original.commitFingerprint(), proposal);
    }

    final class Selected implements Prepared {
        private final MetaWriteQualityGate.Authorization authorization;
        private final AtomicBoolean entered = new AtomicBoolean();
        private volatile boolean committed;

        private Selected(MetaWriteQualityGate.Authorization authorization) {
            this.authorization = authorization;
        }

        WriteQualityRules.Permit permit() {
            return authorization.permit();
        }

        @Override
        public void requireCommit(DistributedWriteCommitContext context) {
            authorization.requireCommit(context);
        }

        void candidate(ManagedIcebergCatalogIntentCodec.Intent intent, ByteString operation, Instant deadline,
                MetaCallDeadline workflow) {
            if (!entered.compareAndSet(false, true)) {
                throw new IllegalStateException("The original managed proposal has already entered");
            }
            var proposal = ManagedIcebergCatalogIntentCodec.original(intent, operation, deadline);
            var event = event(permit().original(),
                    Optional.of(HexFormat.of().formatHex(proposal.intentSha256().toByteArray())));
            journal.publishWrite(event, MetaWriteFrame.candidate(event, proposal), deadline, workflow);
        }

        void confirm() {
            if (!entered.get()) throw new IllegalStateException("Original proposal missing");
            committed = true;
        }

        @Override
        public void requireCommitted() {
            if (!committed) throw new IllegalStateException("Managed catalog publication is unresolved");
        }
    }
}
