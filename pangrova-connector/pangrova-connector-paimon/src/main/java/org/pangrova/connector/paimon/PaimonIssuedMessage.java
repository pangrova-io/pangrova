package org.pangrova.connector.paimon;

import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

/** Single ordinary Parquet append message from the official SDK. Only its physically issued logical name changes. */
final class PaimonIssuedMessage {
    private static final int MAX_BYTES = 1024 * 1024;

    private PaimonIssuedMessage() {}

    static byte[] rename(List<CommitMessage> messages, PaimonIssuedDraft.Completed draft, String issuedName,
            long rows, long schema, long parentSnapshot) throws IOException {
        if (messages.size() != 1) throw new IOException("Paimon Worker SDK produced multiple append messages");
        var original = ordinary(messages.get(0), schema, parentSnapshot);
        var file = original.newFilesIncrement().newFiles().get(0);
        if (!file.fileName().equals(draft.sdkName()) || file.fileSize() != draft.bytes() || file.rowCount() != rows) {
            throw new IOException("Paimon SDK metadata differs from its authored draft");
        }
        var renamed = withFile(original, file.rename(issuedName));
        var roundTrip = withFile(renamed, renamed.newFilesIncrement().newFiles().get(0).rename(file.fileName()));
        if (!Arrays.equals(encode(original), encode(roundTrip))) {
            throw new IOException("Paimon SDK rename changed original non-name metadata");
        }
        return encode(renamed);
    }

    static CommitMessage decode(PaimonWorkerWriteReceipt receipt, long schema, long parentSnapshot) throws IOException {
        byte[] wire = receipt.sdkFragment();
        if (wire.length <= Integer.BYTES || wire.length > MAX_BYTES) throw new IOException("Invalid SDK message size");
        var codec = new CommitMessageSerializer();
        var data = ByteBuffer.wrap(wire);
        int version = data.getInt();
        if (version != codec.getVersion()) throw new IOException("Unsupported current Paimon SDK message version");
        byte[] payload = new byte[data.remaining()];
        data.get(payload);
        var message = ordinary(codec.deserialize(version, payload), schema, parentSnapshot);
        var file = message.newFilesIncrement().newFiles().get(0);
        if (!new org.apache.paimon.fs.Path(receipt.object().uri()).getName().equals(file.fileName())
                || receipt.object().revision().sizeBytes() != file.fileSize()
                || !Arrays.equals(wire, encode(message))) {
            throw new IOException("Paimon Worker message differs from exact original object");
        }
        return message;
    }

    private static byte[] encode(CommitMessage message) throws IOException {
        var codec = new CommitMessageSerializer();
        byte[] raw = codec.serialize(message);
        if (raw.length <= 0 || raw.length > MAX_BYTES - Integer.BYTES) {
            throw new IOException("Paimon SDK commit message exceeds its bound");
        }
        return ByteBuffer.allocate(Integer.BYTES + raw.length).putInt(codec.getVersion()).put(raw).array();
    }

    private static CommitMessageImpl ordinary(CommitMessage message, long schema, long parentSnapshot)
            throws IOException {
        if (!(message instanceof CommitMessageImpl original)
                || original.bucket() != 0 || original.partition().getFieldCount() != 0
                || !Integer.valueOf(-1).equals(original.totalBuckets()) || !original.compactIncrement().isEmpty()) {
            throw new IOException("Paimon issued message is not ordinary unpartitioned append");
        }
        if (parentSnapshot < 0 || (original.checkFromSnapshot() != null
                && original.checkFromSnapshot().longValue() != parentSnapshot)) {
            throw new IOException("Paimon SDK row-id check differs from the exact original parent snapshot");
        }
        var files = original.newFilesIncrement();
        if (files.newFiles().size() != 1 || !files.deletedFiles().isEmpty() || !files.changelogFiles().isEmpty()
                || !files.newIndexFiles().isEmpty() || !files.deletedIndexFiles().isEmpty()) {
            throw new IOException("Paimon issued message has non-append file effects");
        }
        var file = files.newFiles().get(0);
        requireFile(file, schema);
        return original;
    }

    private static void requireFile(DataFileMeta file, long schema) throws IOException {
        if (!"parquet".equals(file.fileFormat()) || file.fileSize() <= 0 || file.rowCount() <= 0
                || file.schemaId() != schema || !file.extraFiles().isEmpty() || file.externalPath().isPresent()
                || file.deleteRowCount().orElse(0L) != 0 || file.embeddedIndex() != null) {
            throw new IOException("Paimon issued file is outside the ordinary Parquet cohort");
        }
    }

    private static CommitMessageImpl withFile(CommitMessageImpl original, DataFileMeta file) {
        return new CommitMessageImpl(original.partition(), original.bucket(), original.totalBuckets(),
                new DataIncrement(List.of(file), List.of(), List.of()), original.compactIncrement(),
                original.checkFromSnapshot());
    }
}
