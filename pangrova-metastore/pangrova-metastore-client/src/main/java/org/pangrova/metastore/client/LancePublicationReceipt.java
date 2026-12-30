package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Select a retained SDK commit from the authenticated proposal. No live owner or SDK call is involved. */
record LancePublicationReceipt(AcceptedRecord record, String fingerprint, UUID table, long head, String manifest) {
    private static final int SHA = 32;
    private static final int UUID_BYTES = 16;
    private static final int WINNER_BYTES = 2 * SHA + Long.BYTES;
    private static final int MAX_WINNERS = 256;
    private static final int MAX_TEXT = 1024;
    private static final int FINAL = 5;
    private static final int PUBLISH = 7;
    private static final String MESSAGE = "Lance proposal differs from the historical commit";

    void require(byte[] operation, byte[] body) {
        try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
            if (!Arrays.equals(operation, LanceOrdinarySlotClient.operation(body))) throw invalid(MESSAGE);
            var owner = record.owner();
            var header = encode(out -> {
                new SourceCoordinatorActor(digestBytes(owner.originalCertificateSha256()),
                        owner.originalEnrollmentRevision(), owner.coordinatorId(), owner.coordinatorIncarnation())
                        .write(out);
                out.write(digestBytes(fingerprint));
                out.writeInt(0);
            });
            expect(in, header);
            byte[] commitment = in.readNBytes(SHA);
            if (in.readUnsignedByte() != FINAL) throw invalid(MESSAGE);
            int start = body.length - in.available();
            requireQuery(in);
            requireObjects(in, body, start, commitment);
            if (in.read() != -1) throw invalid(MESSAGE);
        } catch (IOException malformed) {
            throw new IllegalArgumentException(MESSAGE, malformed);
        }
    }

    private void requireQuery(DataInputStream in) throws IOException {
        var owner = record.owner();
        expect(in, encode(out -> {
            SourceCatalogIntentCodec.writeOwner(out, owner.queryId(), owner.coordinatorId(),
                    owner.coordinatorIncarnation(), owner.originalFence(), owner.originalCertificateSha256(),
                    owner.originalEnrollmentRevision());
            out.write(digestBytes(record.accepted().acceptanceSha256()));
            text(out, record.subject().principal(), MAX_TEXT);
        }));
        if (in.readLong() <= 0) throw invalid(MESSAGE);
        expect(in, encode(out -> text(out, record.subject().tenant(), MAX_TEXT)));
        skipNames(in); // catalog, incarnation, schema, table
        if (!new UUID(in.readLong(), in.readLong()).equals(table) || in.readLong() <= 0 || in.readLong() != head) {
            throw invalid(MESSAGE);
        }
        expect(in, digestBytes(fingerprint));
        in.readLong(); // rule revision
        int proof = in.readUnsignedByte();
        if (proof > 1) throw invalid(MESSAGE);
        if (proof == 1) in.skipNBytes(3 * SHA + Long.BYTES);
        in.skipNBytes(UUID_BYTES + SHA);
        skipNames(in); // original worker, endpoint, domain, incarnation
        in.skipNBytes(3 * Long.BYTES + SHA);
        int count = in.readUnsignedShort();
        if (count < 1 || count > MAX_WINNERS) throw invalid(MESSAGE);
        in.skipNBytes((long) count * WINNER_BYTES + SHA);
    }

    private void requireObjects(DataInputStream in, byte[] body, int start, byte[] commitment) throws IOException {
        long transactionBytes = in.readLong();
        byte[] transaction = in.readNBytes(SHA);
        long manifestBytes = in.readLong();
        expect(in, digestBytes(manifest));
        var digest = Sha256Digests.sha256();
        digest.update(body, start, body.length - in.available() - start);
        if (!Arrays.equals(digest.digest(), commitment) || in.readUnsignedByte() != PUBLISH) throw invalid(MESSAGE);
        var first = ImmutableRootRefCodec.readObject(in);
        var second = ImmutableRootRefCodec.readObject(in);
        var tx = first.revision();
        var root = second.revision();
        if (!Arrays.equals(transaction, digestBytes(first.contentSha256()))
                || !manifest.equals(second.contentSha256()) || transactionBytes != tx.sizeBytes()
                || manifestBytes != root.sizeBytes() || tx.provider() != root.provider()
                || !tx.scopeSha256().equals(root.scopeSha256()) || tx.objectKey().equals(root.objectKey())
                || !root.objectKey().endsWith("/_pangrova/prepared/" + fingerprint + ".manifest")) {
            throw invalid(MESSAGE);
        }
    }

    private static void expect(DataInputStream in, byte[] expected) throws IOException {
        if (!Arrays.equals(in.readNBytes(expected.length), expected)) throw invalid(MESSAGE);
    }

    private static void skipNames(DataInputStream in) throws IOException {
        for (int i = 0; i < 4; i++) {
            int length = in.readUnsignedShort();
            if (length < 1 || length > MAX_TEXT) throw invalid(MESSAGE);
            in.skipNBytes(length);
        }
    }
}
