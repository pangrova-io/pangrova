package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Outcome;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Receipt;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;
import org.pangrova.coordinator.query.task.ManagedWriteJournal;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalIntentCodec.WriteFields;
import org.pangrova.metastore.client.WriteQualityRules;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.io.IOException;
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
                || entry.publication() != null) {
            throw new SecurityException("Expected an original guarded table write");
        }
        var original = authorization.permit().original();
        var owner = original.owner().anchor();
        if (!owner.ownerId().equals(entry.ownerId()) || !owner.ownerIncarnation().equals(entry.ownerIncarnation())
                || owner.fencingToken() != entry.executionFencingToken()) {
            throw new SecurityException("Write intent differs from the original execution owner");
        }
        authorization.requireCommit(entry.commitContext());
        if (entry.authorizationReceipt().declaration().hasGeneratedColumns() != authorization.generated().isPresent()) {
            throw new SecurityException("Generated INSERT authorization changed");
        }
        var stream = evidence(entry);
        var event = event(original, Optional.empty());
        journal.publishWrite(event, MetaWriteFrame.redo(event, entry));
        authorization.paimon().ifPresent(readback -> readback.verify(entry));
        return new Selected(authorization, stream);
    }

    static Optional<ManagedIcebergCatalogIntentCodec.StreamCommit> evidence(WriteCommitEntry entry) {
        if (entry.cdcSource() == null) return Optional.empty();
        var fence = entry.cdcSource().fence().orElseThrow(() -> new SecurityException("Missing CDC publication fence"));
        var original = new org.pangrova.connector.api.commit.WriteCommitFingerprint.Intent(
                entry.queryId(), entry.tenantId(), entry.catalogName(), entry.tableName(), entry.writeMode(),
                entry.baseSnapshotId(), entry.writeOutputBinding(), entry.principal(), entry.authorizationReceipt(),
                null, entry.cdcSource());
        var bytes = org.pangrova.connector.api.commit.WriteCommitFingerprint.cdcEvidence(original, entry.fragments());
        if (!org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes).equals(entry.commitFingerprint())) {
            throw new SecurityException("CDC publication is bound to a different original");
        }
        return Optional.of(new ManagedIcebergCatalogIntentCodec.StreamCommit(fence.streamEpoch(),
                fence.maintenanceTerm(), ByteString.copyFrom(bytes)));
    }

    private static WriteFields event(WriteQualityRules.Original original, Optional<String> proposal) {
        return new WriteFields(original.owner(), UUID.randomUUID(), original.acceptanceSha256(),
                original.commitFingerprint(), proposal);
    }

    final class Selected implements Prepared {
        private final MetaWriteQualityGate.Authorization authorization;
        private final AtomicBoolean entered = new AtomicBoolean();
        private volatile boolean committed;

        private final Optional<ManagedIcebergCatalogIntentCodec.StreamCommit> stream;

        private Selected(MetaWriteQualityGate.Authorization authorization,
                Optional<ManagedIcebergCatalogIntentCodec.StreamCommit> stream) {
            this.stream = stream;
            this.authorization = authorization;
        }

        private ManagedIcebergCatalogIntentCodec.GeneratedAppend append;

        synchronized Optional<ManagedIcebergCatalogIntentCodec.GeneratedAppend> generated(String uri) {
            if (append != null) throw new SecurityException("Generated append already issued");
            append = authorization.generated().map(prepare -> prepare.apply(uri)).orElse(null);
            return Optional.ofNullable(append);
        }

        Optional<ManagedIcebergCatalogIntentCodec.StreamCommit> stream() {
            return stream;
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
            if (!(intent.action() instanceof ManagedIcebergCatalogIntentCodec.CommitTable write)
                    || !stream.equals(write.stream()) || !Optional.ofNullable(append).equals(write.generated())
                    || write.generated().isPresent() != authorization.generated().isPresent()) {
                throw new SecurityException("Original stream projection changed during publication");
            }
            if (!entered.compareAndSet(false, true)) {
                throw new IllegalStateException("The original managed proposal has already entered");
            }
            var proposal = ManagedIcebergCatalogIntentCodec.original(intent, operation, deadline);
            var event = event(permit().original(),
                    Optional.of(HexFormat.of().formatHex(proposal.intentSha256().toByteArray())));
            journal.publishWrite(event, MetaWriteFrame.candidate(event, proposal), deadline, workflow);
        }

        /** Only the original proposal and the same absolute workflow can consume an ambiguous CAS. */
        Receipt resolve(ManagedIcebergCatalogIntentCodec.Intent intent, ByteString operation, Instant deadline,
                MetaCallDeadline workflow) {
            if (!entered.get() || committed) throw new IllegalStateException("No pending managed proposal");
            try {
                var original = permit().original();
                var proof = journal.resolveWrite(original, deadline, workflow);
                if (proof.isEmpty()) return Receipt.unknown("Original write remains unresolved");
                var selected = proof.orElseThrow().requireOriginal(intent, operation, deadline);
                workflow.requireLive();
                confirm();
                return new Receipt(Outcome.APPLIED, selected.namespaceRevision(), selected.headRevision(),
                        selected.metadataLocation(), "confirmed by original execution and both immutable frames");
            } catch (IOException | StatusRuntimeException | IllegalStateException | IllegalArgumentException failure) {
                // Missing evidence cannot authorize a retry or the disposal of an external object.
                return Receipt.unknown("Cannot establish the exact original write receipt");
            }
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
