package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.metastore.client.*;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;

/**
 * Only the actual foreground SQL commit owner can reserve one native journal for its frozen REDO.
 */
final class MetaOrdinaryNativeProducer {
    private MetaOrdinaryNativeProducer() {}

    record Pending(ManagedFormatIntentCodec.Write write,com.google.protobuf.ByteString originalOperation){}

    static Pending admit(
            MetaOrdinaryIcebergCommit source,
            MetaWriteJournal.Selected selected,
            WriteCommitEntry entry,
            OrdinaryIcebergAppendClient originals,
            OrdinaryIcebergAppendClient.Owner owner,
            SourcePublicationAuthorityClient writes,
            Instant deadline,
            MetaCallDeadline flow,
            Runnable current)
            throws IOException {
        current.run();
        var proof = originals.nativeOriginal(owner, deadline, flow);
        selected.requireOrdinaryRedo(source, entry, proof);
        var raw = entry.fragments();
        var fingerprint =
                WriteCommitFingerprint.compute(
                        new WriteCommitFingerprint.Intent(
                                entry.queryId(),
                                entry.tenantId(),
                                entry.catalogName(),
                                entry.tableName(),
                                "INSERT",
                                entry.baseSnapshotId(),
                                entry.writeOutputBinding(),
                                entry.principal(),
                                entry.authorizationReceipt(),
                                null),
                        raw);
        if (!fingerprint.equals(entry.commitFingerprint())
                || !fingerprint.equals(entry.idempotencyKey())
                || raw.isEmpty())
            throw new SecurityException("Changed elected original INSERT or unresolved write");
        var fragments = Sha256Digests.sha256();
        fragments.update(
                "PANGROVA-META-ORIGINAL-ELECTED-FRAGMENTS-V17\0"
                        .getBytes(StandardCharsets.US_ASCII));
        fragments.update(ByteBuffer.allocate(Integer.BYTES).putInt(raw.size()).array());
        raw.stream()
                .map(Sha256Digests::sha256Hex)
                .sorted()
                .map(HexFormat.of()::parseHex)
                .forEach(fragments::update);
        var w =
                proof.write(
                        ManagedInsertAuthority.authorizationSha256(entry.authorizationReceipt()),
                        HexFormat.of().formatHex(fragments.digest()),
                        Sha256Digests.sha256Hex(entry.writeOutputBinding()));
        var action = proof.pending();
        var operation=ManagedFormatIntentCodec.ordinaryOperation(w,action);
        var call =
                writes.originalManagedFormat(
                        w, action, operation, deadline);
        current.run();
        var ack = writes.mutate(call, flow);
        var known =
                ack instanceof SourcePublicationAuthorityClient.Known k
                        ? k
                        : writes.resolve(call, deadline, flow)
                                        instanceof SourcePublicationAuthorityClient.Known k
                                ? k
                                : null;
        if (known == null
                || known.receipt().getAppliedRevision() <= proof.recordedAt()
                || !known.receipt()
                        .getManagedFormat()
                        .getHeadSha256()
                        .equals(
                                com.google.protobuf.ByteString.copyFrom(
                                        HexFormat.of().parseHex(proof.parent()))))
            throw new IOException(
                    "Original native admission is unconfirmed; no SDK metadata can be submitted");
        current.run();
        return new Pending(w,operation);
    }
}
