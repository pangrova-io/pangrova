package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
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
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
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
        if (entry.cdcSource() != null) throw new SecurityException("CDC requires original Worker receipts");
        return record(entry, publication, Optional.empty());
    }

    Selected recordCdc(CdcPreparedExecution cohort, Publication authorization) {
        return record(cohort.intent(), authorization, Optional.of(cohort));
    }

    private Selected record(WriteCommitEntry entry, Publication publication, Optional<CdcPreparedExecution> cohort) {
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
        var bytes = MetaWriteFrame.redo(event, entry, cohort);
        journal.publishWrite(event, bytes);
        var acceptedRedo=authorization.ordinary().map(unused->Boolean.TRUE).or(()->authorization.privateNative().map(unused->Boolean.TRUE)).map(unused->new AcceptedRedo(event.eventId(),bytes.length,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes)));
        authorization.paimon().ifPresent(readback -> readback.verify(entry));
        return new Selected(authorization, stream, entry,acceptedRedo);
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

    private record AcceptedRedo(UUID event,long length,String sha256) {}

    final class Selected implements Original {
        private final MetaWriteQualityGate.Authorization authorization;
        private final WriteCommitEntry redo;
        private final Optional<AcceptedRedo> acceptedRedo;
        private final AtomicBoolean originalStarted = new AtomicBoolean();
        private final AtomicBoolean entered = new AtomicBoolean();
        private volatile boolean committed;

        private final Optional<ManagedIcebergCatalogIntentCodec.StreamCommit> stream;

        private Selected(MetaWriteQualityGate.Authorization authorization,
                Optional<ManagedIcebergCatalogIntentCodec.StreamCommit> stream, WriteCommitEntry redo,Optional<AcceptedRedo> acceptedRedo) {
            this.acceptedRedo=acceptedRedo;
            this.redo = redo;
            this.stream = stream;
            this.authorization = authorization;
        }

        void requireOrdinaryRedo(MetaOrdinaryIcebergCommit source,WriteCommitEntry entry,org.pangrova.metastore.client.OrdinaryIcebergAppendClient.NativeOriginal original){
            var body=acceptedRedo.orElseThrow();
            if (!originalStarted.get()||entered.get()||authorization.ordinary().orElseThrow()!=source||redo!=entry
                    ||!body.event().equals(original.event())||body.length()!=original.redo().revision().sizeBytes()
                    ||!body.sha256().equals(original.redo().contentSha256()))
                throw new SecurityException("The original SQL REDO, event or immutable object was replaced");
        }

        void requirePrivateMaterializationRedo(MetaPrivateMaterializationNativeProducer source,WriteCommitEntry entry,
                org.pangrova.metastore.client.PrivateMaterializationNativeClient.Original original) {
            var body=acceptedRedo.orElseThrow();
            if (!originalStarted.get() || entered.get() || authorization.privateNative().orElseThrow()!=source || redo!=entry
                    || !body.event().equals(original.event()) || body.length()!=original.redo().revision().sizeBytes()
                    || !body.sha256().equals(original.redo().contentSha256())) {
                throw new SecurityException("Original private SQL REDO event/reference changed");
            }
        }

        private String privatePreparation;
        synchronized void bindPrivatePreparation(MetaPrivateMaterializationNativeProducer source,WriteCommitEntry entry,
                org.pangrova.metastore.client.PrivateMaterializationNativeClient.Prepared prepared) {
            requirePrivateMaterializationRedo(source,entry,prepared.original());
            if(privatePreparation!=null)throw new SecurityException("Original private native preparation already selected");
            org.pangrova.common.crypto.Sha256Digests.requireSha256(prepared.commitment(),"private SDK preparation");
            privatePreparation=prepared.commitment();
        }

        private String ordinaryPreparation;
        synchronized void bindOrdinaryPreparation(MetaOrdinaryIcebergCommit selected, String preparation) {
            if (!originalStarted.get() || authorization.ordinary().orElseThrow()!=selected || ordinaryPreparation!=null
                    || entered.get()) throw new SecurityException("Changed original ordinary Iceberg preparation");
            org.pangrova.common.crypto.Sha256Digests.requireSha256(preparation,"first APPEND prepared commitment");
            ordinaryPreparation=preparation;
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

        @Override
        public CommittedWrite commitOriginal(ManagedInsertAuthority.Approval approval, WriteCommitEntry entry) {
            requireCommit(entry.commitContext());
            if (!originalStarted.compareAndSet(false, true) || entry.cdcSource() != null || entry.copyFile() != null
                    || !approval.receipt().equals(entry.authorizationReceipt())) {
                throw new SecurityException("Original managed publication changed or already started");
            }
            if (approval.ordinaryIcebergAppend()) {
                var ordinary = authorization.ordinary().orElseThrow();
                if (ordinary.approval() != approval) throw new SecurityException("Ordinary first-append allocation changed");
                return ordinary.commit(entry, this);
            }
            if (approval instanceof MetaManagedInsert.RefreshSelected selected) {
                var producer=authorization.privateNative().orElseThrow();
                if (producer.approval()!=selected) throw new SecurityException("Private refresh allocation changed");
                return producer.commit(this,entry);
            }
            if (approval instanceof MetaPaimonInsert.Selected selected) {
                var readback = authorization.paimon().orElseThrow();
                if (selected != readback.selected()) throw new SecurityException("Paimon allocation changed");
                return readback.commit(entry, this);
            }
            if (approval instanceof ManagedInsertAuthority.LanceApproval selected) {
                var readback = authorization.lance().orElseThrow();
                if (selected != readback.selected()) throw new SecurityException("Lance allocation changed");
                return readback.runtime().lancePublication().publish(permit(), selected, entry, this);
            }
            throw new SecurityException("Unknown managed original writer");
        }

        void beginEvents(DistributedWriteCommitContext context) {
            requireCommit(context);
            if (stream.isEmpty() || authorization.paimon().isPresent() || authorization.lance().isPresent()
                    || authorization.generated().isPresent() || context.publication() != this
                    || !originalStarted.compareAndSet(false, true)) {
                throw new SecurityException("Original stream publication changed or already started");
            }
        }

        WriteCommitEntry eventRedo(DistributedWriteCommitContext context) {
            requireCommit(context);
            if (context.publication() != this || !originalStarted.get() || committed || stream.isEmpty()) {
                throw new SecurityException("No original event publication in progress");
            }
            return redo;
        }

        void eventCandidate(EncodedIntent proposal, Instant deadline, MetaCallDeadline workflow) {
            if (proposal.discriminator() != org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_EVENT_SLOT_VALUE
                    || !originalStarted.get() || stream.isEmpty() || !proposal.originalDeadline().equals(deadline)) {
                throw new SecurityException("Foreign realtime proposal");
            }
            recordCandidate(proposal, deadline, workflow);
        }

        void genesisCandidate(ManagedInsertAuthority.BlobExtentApproval approved, EncodedIntent proposal,
                Instant deadline, MetaCallDeadline workflow) {
            if (!originalStarted.get() || authorization.lance().orElseThrow().selected() != approved
                    || proposal.discriminator() != org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_ACCEPT_VALUE
                    || !proposal.originalDeadline().equals(deadline)) throw new SecurityException("Changed original GENESIS SQL proposal");
            recordCandidate(proposal,deadline,workflow);
        }

        void confirmExtent(ManagedInsertAuthority.BlobExtentApproval approved,EncodedIntent proposal,String fingerprint,long expectedHead, Instant deadline, MetaCallDeadline workflow) throws java.io.IOException {
            if (!entered.get() || committed) throw new IllegalStateException("No pending original SQL GENESIS proposal");
            var record=journal.resolveWrite(permit().original(),deadline,workflow).orElseThrow(
                    () -> new IllegalStateException("Original SQL GENESIS finalization remains unknown"));
            record.requireProposal(proposal.discriminator(),proposal.operationId().toByteArray(),deadline,
                    proposal.canonicalOriginalBody().toByteArray());
            var head=record.committedSourceHead();
            if (head.sourceKind()!=org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_ACCEPT
                    || !record.commitFingerprint().equals(fingerprint) || expectedHead<=0 || head.expectedRevision()!=expectedHead
                    || head.committedRevision()!=Math.addExact(expectedHead,1) || !head.table().equals(MetaLanceInsert.stableId(approved)))
                throw new SecurityException("SQL journal did not commit original GENESIS");
            workflow.requireLive();confirm();
        }

        void candidate(EncodedIntent proposal, Instant deadline, MetaCallDeadline workflow) {
            int expected = authorization.lance().isPresent()
                    ? org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT_VALUE
                    : org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_PUBLICATION_VALUE;
            if (!originalStarted.get() || proposal.discriminator() != expected
                    || !proposal.originalDeadline().equals(deadline)) {
                throw new SecurityException("Foreign managed publication proposal");
            }
            recordCandidate(proposal, deadline, workflow);
        }

        void candidate(ManagedIcebergCatalogIntentCodec.Intent intent, ByteString operation, Instant deadline,
                MetaCallDeadline workflow) {
            if (!(intent.action() instanceof ManagedIcebergCatalogIntentCodec.CommitTable write)
                    || !stream.equals(write.stream()) || !Optional.ofNullable(append).equals(write.generated())
                    || write.generated().isPresent() != authorization.generated().isPresent()
                    || authorization.ordinary().isPresent() && (ordinaryPreparation == null
                        || !write.nativePreparationSha256().equals(Optional.of(ordinaryPreparation)))) {
                throw new SecurityException("Original stream projection changed during publication");
            }
            if (authorization.privateNative().isPresent()
                    && (privatePreparation==null || !originalStarted.get()
                        || !write.nativePreparationSha256().equals(Optional.of(privatePreparation)))) {
                throw new SecurityException("Private refresh cannot publish via an unqualified direct SDK callback");
            }
            if (authorization.paimon().isPresent() || authorization.lance().isPresent()) {
                throw new SecurityException("Native publication cannot propose an Iceberg mutation");
            }
            recordCandidate(ManagedIcebergCatalogIntentCodec.original(intent, operation, deadline), deadline, workflow);
        }

        private void recordCandidate(EncodedIntent proposal, Instant deadline, MetaCallDeadline workflow) {
            if (!entered.compareAndSet(false, true)) {
                throw new IllegalStateException("The original managed proposal has already entered");
            }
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
