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
    private static final int MAX_WINNERS = 256;
    private static final int MAX_TEXT = 1024;
    private static final int FINAL = 5;
    private static final int PUBLISH = 7;
    private static final String MESSAGE = "Lance proposal differs from the historical commit";

    QueryJournalWrite.LanceJoin require(byte[] operation, byte[] body) {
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
            var issued = requireQuery(in);
            var objects = requireObjects(in, body, start, commitment);
            if (in.read() != -1) throw invalid(MESSAGE);
            return new QueryJournalWrite.LanceJoin(issued.id(), issued.request(), issued.worker(), issued.endpoint(),
                    issued.domain(), issued.incarnation(), issued.base(), issued.rows(), issued.winners(), issued.joined(),
                    objects[0], objects[1]);
        } catch (IOException malformed) {
            throw new IllegalArgumentException(MESSAGE, malformed);
        }
    }

    private record Issued(String id, String request, String worker, String endpoint, String domain, String incarnation,
            long base, long rows, java.util.List<QueryJournalWrite.LanceWinner> winners, String joined) {}
    private Issued requireQuery(DataInputStream in) throws IOException {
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
        String id = hex(in, UUID_BYTES), request = hex(in, SHA);
        String worker = name(in), endpoint = name(in), domain = name(in), incarnation = name(in);
        long timestamp = in.readLong(), base = in.readLong(), rows = in.readLong();
        if (timestamp < 0 || base < 0 || rows < 0) throw invalid(MESSAGE);
        in.skipNBytes(SHA); // original next source payload
        var winners = readWinnerCohort(in);
        return new Issued(id, request, worker, endpoint, domain, incarnation, base, rows, winners, hex(in, SHA));
    }

    /** Read the complete elected cohort and, for frozen Stage appends only, its matching actual projection. */
    static java.util.List<QueryJournalWrite.LanceWinner> readWinnerCohort(DataInputStream in) throws IOException {
        int marker = in.readUnsignedShort();
        int count = marker & 0x7fff;
        if (count < 1 || count > MAX_WINNERS) throw invalid(MESSAGE);
        var winners = new java.util.ArrayList<QueryJournalWrite.LanceWinner>(count);
        for (int i = 0; i < count; i++) {
            var admission = hex(in, SHA); long written = in.readLong();
            if (written < 0) throw invalid(MESSAGE);
            winners.add(new QueryJournalWrite.LanceWinner(admission, written, hex(in, SHA)));
        }
        if ((marker & 0x8000) != 0) {
            // The frozen Stage projection and the one observed by the original elected SDK must agree.
            var frozen = in.readNBytes(SHA);
            if (frozen.length != SHA || Arrays.equals(frozen, new byte[SHA])) throw invalid(MESSAGE);
            expect(in, frozen);
        }
        return java.util.List.copyOf(winners);
    }

    private TransferObject[] requireObjects(DataInputStream in, byte[] body, int start, byte[] commitment) throws IOException {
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
        return new TransferObject[]{new TransferObject(tx, first.contentSha256()), new TransferObject(root, second.contentSha256())};
    }

    private static String hex(DataInputStream in, int size) throws IOException {
        byte[] value=in.readNBytes(size);
        if (value.length!=size) throw invalid(MESSAGE);
        return java.util.HexFormat.of().formatHex(value);
    }

    private static String name(DataInputStream in) throws IOException {
        int length=in.readUnsignedShort();
        if (length < 1 || length > MAX_TEXT) throw invalid(MESSAGE);
        var bytes=in.readNBytes(length); if (bytes.length!=length) throw invalid(MESSAGE);
        var decoded=java.nio.charset.StandardCharsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(bytes)).toString();
        if (decoded.isBlank()) throw invalid(MESSAGE);
        return decoded;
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
