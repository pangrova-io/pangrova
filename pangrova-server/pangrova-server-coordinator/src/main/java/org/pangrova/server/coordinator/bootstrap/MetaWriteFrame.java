package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.metastore.client.QueryJournalIntentCodec.WriteFields;
import org.pangrova.metastore.client.QueryJournalWrite;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Optional;

/** Versioned payloads in the authenticated journal provider. No in-process SDK handle is serialized. */
final class MetaWriteFrame {
    private static final int FORMAT = 0x50575701;
    private static final int NANOS_PER_SECOND = 1_000_000_000;

    private MetaWriteFrame() {}

    static byte[] redo(WriteFields event, WriteCommitEntry entry) {
        return redo(event, entry, Optional.empty());
    }

    static byte[] redo(WriteFields event, WriteCommitEntry entry, Optional<CdcPreparedExecution> cohort) {
        if (cohort.isPresent() && cohort.orElseThrow().intent() != entry) {
            throw new SecurityException("Different CDC Worker intent");
        }
        if (event.sourceIntentSha256().isPresent() || entry.copyFile() != null
                || entry.publication() != null || entry.state() != WriteCommitState.PENDING
                || !event.commitFingerprint().equals(entry.commitFingerprint())) {
            throw new IllegalArgumentException("Expected one pending managed write");
        }
        return redo(event.canonicalBytes(), entry, cohort);
    }

    private static byte[] redo(byte[] prefix, WriteCommitEntry entry, Optional<CdcPreparedExecution> cohort) {
        var declaration = entry.authorizationReceipt().declaration();
        return encode(prefix, out -> {
            text(out, entry.queryId());
            text(out, entry.catalogName());
            text(out, entry.tableName());
            out.writeLong(entry.timestampMs());
            text(out, entry.writeMode());
            text(out, entry.tenantId());
            text(out, entry.principal());
            bytes(out, entry.authorizationReceipt().authorizationScope());
            text(out, declaration.table().catalog());
            text(out, declaration.table().schema());
            text(out, declaration.table().table());
            text(out, declaration.schemaSha256());
            text(out, declaration.generatedColumnsSha256());
            out.writeBoolean(declaration.hasGeneratedColumns());
            out.writeLong(entry.baseSnapshotId());
            bytes(out, entry.writeOutputBinding());
            text(out, entry.ownerId());
            text(out, entry.ownerIncarnation());
            out.writeLong(entry.executionFencingToken());
            var fragments = entry.fragments();
            out.writeInt(fragments.size());
            for (byte[] fragment : fragments) bytes(out, fragment);
            if (entry.cdcSource() != null) {
                bytes(out, MetaWriteJournal.evidence(entry).orElseThrow().transcript().toByteArray());
                if (cohort.isPresent()) MetaCdcCohort.write(out, cohort.orElseThrow());
            }
        });
    }

    /** The typed source selected this real immutable REDO. Matching only the fingerprint is insufficient. */
    static void requireRecordedRedo(WriteFields event, WriteCommitEntry entry,
            org.pangrova.metastore.client.TransferObject ref) {
        var encoded=redo(event,entry,Optional.empty());
        if(encoded.length!=ref.revision().sizeBytes()
                ||!org.pangrova.common.crypto.Sha256Digests.matchesSha256(encoded,ref.contentSha256())) {
            throw new SecurityException("Current elected REDO does not match the original custodied frame");
        }
    }

    static WriteCommitEntry readRedo(WriteFields event, byte[] content) throws IOException {
        return readFrame(event, content).entry();
    }

    static CdcPreparedExecution readCdc(WriteFields event, byte[] content) throws IOException {
        return readFrame(event, content).cohort().orElseThrow(() -> new IOException("Missing original CDC cohort"));
    }

    record Frame(WriteCommitEntry entry, Optional<CdcPreparedExecution> cohort) {}

    private static Frame readFrame(WriteFields event, byte[] content) throws IOException {
        var owner = event.owner().anchor();
        return readRedo(event.canonicalBytes(), content, event.commitFingerprint(), owner.executionId(),
                owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken());
    }

    static void requireOriginals(AcceptedRecord record, QueryJournalWrite.Originals selected,
            byte[] redo, byte[] proposal) throws IOException {
        validatedOriginal(record, selected, redo, proposal);
    }

    /** Return the elected redo only after verifying its subject and its exact committed source proposal. */
    record ValidatedOriginal(WriteCommitEntry entry, Optional<QueryJournalWrite.LanceJoin> join) {}

    static ValidatedOriginal validatedOriginal(AcceptedRecord record, QueryJournalWrite.Originals selected,
            byte[] redo, byte[] proposal) throws IOException {
        var owner = record.owner();
        var frame = readRedo(selected.redo().canonicalEvent().toByteArray(), redo,
                selected.receipt().commitFingerprint(), owner.queryId(), owner.coordinatorId(),
                owner.coordinatorIncarnation(), owner.originalFence());
        var entry = frame.entry();
        if (entry.cdcSource() != null && frame.cohort().isEmpty()) throw new IOException("Missing CDC cohort");
        if (!entry.tenantId().equals(record.subject().tenant())
                || !entry.principal().equals(record.subject().principal())) {
            throw new IOException("Write redo differs from the authenticated subject");
        }
        try (var in = new DataInputStream(new ByteArrayInputStream(proposal))) {
            var expected = selected.proposal().canonicalEvent().toByteArray();
            if (!Arrays.equals(in.readNBytes(expected.length), expected) || in.readInt() != FORMAT) {
                throw new IOException("Write proposal differs from its original reservation");
            }
            int kind = in.readInt();
            byte[] operation = bytes(in);
            long seconds = in.readLong();
            int nanos = in.readInt();
            if (nanos < 0 || nanos >= NANOS_PER_SECOND) throw new IOException("Invalid write deadline");
            var join = selected.receipt().originalJoin(kind, operation, java.time.Instant.ofEpochSecond(seconds, nanos),
                    bytes(in));
            if (in.read() != -1) throw new IOException("Trailing bytes in selected proposal");
            return new ValidatedOriginal(entry, join);
        }
    }

    static Frame readRedo(byte[] expected, byte[] content, String fingerprint,
            String executionId, String ownerId, String processId, long fence) throws IOException {
        try (var in = new DataInputStream(new ByteArrayInputStream(content))) {
            if (!Arrays.equals(in.readNBytes(expected.length), expected) || in.readInt() != FORMAT) {
                throw new IOException("Write redo event differs from its original reservation");
            }
            String query = text(in);
            String catalog = text(in);
            String table = text(in);
            long timestamp = in.readLong();
            String mode = text(in);
            String tenant = text(in);
            String principal = text(in);
            var receipt = new WriteAuthorizationReceipt(bytes(in), new WriteDeclarationSnapshot(
                    new QualifiedTableName(text(in), text(in), text(in)), text(in), text(in), in.readBoolean()));
            long base = in.readLong();
            byte[] binding = bytes(in);
            String owner = text(in);
            String process = text(in);
            long token = in.readLong();
            int count = in.readInt();
            if (count < 0 || count > in.available() / Integer.BYTES || !query.equals(executionId)
                    || !owner.equals(ownerId) || !process.equals(processId) || token != fence) {
                throw new IOException("Invalid write redo execution or fragment count");
            }
            var fragments = new ArrayList<byte[]>();
            for (int i = 0; i < count; i++) fragments.add(bytes(in));
            var source = in.available() == 0 ? null : org.pangrova.connector.api.commit.CdcWriteTranscript
                    .decode(bytes(in), fingerprint);
            var entry = new WriteCommitEntry(query, catalog, table, WriteCommitState.PENDING, timestamp,
                    fragments, mode, fingerprint, tenant, principal, receipt, base, binding,
                    fingerprint, owner, process, token, null, null, source);
            var cohort = in.available() == 0 ? Optional.<CdcPreparedExecution>empty()
                    : Optional.of(MetaCdcCohort.read(in, entry));
            if (in.read() != -1 || !Arrays.equals(redo(expected, entry, cohort), content)) {
                throw new IOException("Noncanonical write redo");
            }
            return new Frame(entry, cohort);
        }
    }

    static byte[] candidate(WriteFields event, EncodedIntent proposal) {
        if (event.sourceIntentSha256().isEmpty()) throw new IllegalArgumentException("Missing proposal digest");
        return encode(event.canonicalBytes(), out -> {
            out.writeInt(proposal.discriminator());
            bytes(out, proposal.operationId().toByteArray());
            out.writeLong(proposal.originalDeadline().getEpochSecond());
            out.writeInt(proposal.originalDeadline().getNano());
            bytes(out, proposal.canonicalOriginalBody().toByteArray());
        });
    }

    private static byte[] encode(byte[] prefix, Body body) {
        try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
            out.write(prefix);
            out.writeInt(FORMAT);
            body.write(out);
            return buffer.toByteArray();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode managed write journal frame", failure);
        }
    }

    private static void bytes(DataOutputStream out, byte[] value) throws IOException {
        out.writeInt(value.length);
        out.write(value);
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        bytes(out, value.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] bytes(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > in.available()) throw new IOException("Invalid write frame length");
        return in.readNBytes(length);
    }

    private static String text(DataInputStream in) throws IOException {
        return new String(bytes(in), StandardCharsets.UTF_8);
    }

    @FunctionalInterface
    private interface Body {
        void write(DataOutputStream out) throws IOException;
    }
}
