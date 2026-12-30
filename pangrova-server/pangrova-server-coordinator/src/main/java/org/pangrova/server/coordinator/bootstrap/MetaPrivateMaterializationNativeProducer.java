package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.metastore.client.ManagedFormatIntentCodec;
import org.pangrova.metastore.client.MaterializationDefinitionClient;
import org.pangrova.metastore.client.PrivateMaterializationNativeClient;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.Supplier;

/** The original accepted refresh may create one durable Pending SDK journal, not a provider grant. */
record MetaPrivateMaterializationNativeProducer(MetaManagedInsert.RefreshSelected approval,
        MaterializationDefinitionClient.Intent refresh,Supplier<CoordinatorMetaCatalogAuthority.Access> current) {
    MetaPrivateMaterializationNativeProducer {
        Objects.requireNonNull(approval);Objects.requireNonNull(refresh);Objects.requireNonNull(current);
    }

    CommittedWrite commit(MetaWriteJournal.Selected selected,WriteCommitEntry entry) {
        try {
            var frozen=admit(selected,entry);
            // Pending is durable original custody, not permission to call TableOperations or PUT.
            // Only the common qualified SDK slot producer may continue this exact journal.
            throw new IllegalStateException("Private native preparation has not produced a verified original provider receipt");
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException("Original private materialization native admission remains unconfirmed",failure);
        }
    }

    PrivateMaterializationNativeClient.Original admit(MetaWriteJournal.Selected selected,WriteCommitEntry entry)
            throws java.io.IOException {
        var access=current.get();approval.requireCurrent();
        var original=selected.permit().original();
        if (!original.owner().equals(refresh.owner()) || !original.acceptanceSha256().equals(refresh.acceptanceSha256())
                || original.scope().authorizationRevision()!=refresh.scope().authorizationRevision()
                || !entry.queryId().equals(refresh.owner().anchor().executionId()) || !approval.receipt().equals(entry.authorizationReceipt())
                || !entry.catalogName().equals(refresh.name().catalog()) || entry.baseSnapshotId()!=-1
                || entry.fragments().size()!=1 || entry.copyFile()!=null || entry.cdcSource()!=null
                || !entry.writeMode().equals("INSERT")) {
            throw new SecurityException("Private native write changed the original accepted refresh");
        }
        var raw=entry.fragments();
        var fingerprint=WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(entry.queryId(),entry.tenantId(),
                entry.catalogName(),entry.tableName(),entry.writeMode(),entry.baseSnapshotId(),entry.writeOutputBinding(),
                entry.principal(),entry.authorizationReceipt(),null),raw);
        if (!fingerprint.equals(entry.commitFingerprint()) || !fingerprint.equals(entry.idempotencyKey())) {
            throw new SecurityException("Original private elected write fingerprint changed");
        }
        var fragments=Sha256Digests.sha256();
        fragments.update("PANGROVA-META-ORIGINAL-ELECTED-FRAGMENTS-V17\0".getBytes(StandardCharsets.US_ASCII));
        fragments.update(ByteBuffer.allocate(Integer.BYTES).putInt(raw.size()).array());
        raw.stream().map(Sha256Digests::sha256Hex).sorted().map(HexFormat.of()::parseHex).forEach(fragments::update);
        var query=new PrivateMaterializationNativeClient.Query(refresh,fingerprint,
                ManagedInsertAuthority.authorizationSha256(entry.authorizationReceipt()),HexFormat.of().formatHex(fragments.digest()),
                Sha256Digests.sha256Hex(entry.writeOutputBinding()));
        var runtime=access.runtime();
        var proof=runtime.privateMaterializationNative().original(query,access.deadline(),access.workflow());
        selected.requirePrivateMaterializationRedo(this,entry,proof);
        var write=proof.write();var action=proof.pending();
        var writes=runtime.sourcePublicationAuthority();
        var call=writes.originalManagedFormat(write,action,ManagedFormatIntentCodec.privateMaterializationOperation(write,action),access.deadline());
        current.get().requireLive();approval.requireCurrent();access.requireLive();
        var response=writes.mutate(call,access.workflow());
        var known=response instanceof SourcePublicationAuthorityClient.Known k ? k
                : writes.resolve(call,access.deadline(),access.workflow()) instanceof SourcePublicationAuthorityClient.Known k ? k : null;
        if (known==null || known.receipt().getAppliedRevision()<=proof.recordedAt()
                || !known.receipt().getManagedFormat().getHeadSha256().equals(com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(proof.parent())))) {
            throw new java.io.IOException("Private original Pending receipt not confirmed");
        }
        current.get().requireLive();access.requireLive();return proof;
    }
}
