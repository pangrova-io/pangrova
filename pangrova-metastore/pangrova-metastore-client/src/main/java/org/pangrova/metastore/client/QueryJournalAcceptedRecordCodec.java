package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedEvent;
import org.pangrova.protocol.meta.v1.QueryJournalTerminalEvent;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/** Sole canonical compact retained journal decoder. Historical owner is not a live anchor. */
@Internal
public final class QueryJournalAcceptedRecordCodec {
    private static final int HASH_BYTES = 32;
    private static final int MAX_OWNER_BYTES = 4096;
    private static final int MAX_SQL_OWNER_BYTES = 2048;
    private static final int MAX_RECORD = 16 * 1024;

    private QueryJournalAcceptedRecordCodec() {}

    public record HistoricalOwner(String queryId, String coordinatorId, String coordinatorIncarnation,
            long originalFence, String originalCertificateSha256, long originalEnrollmentRevision) {}

    public record AcceptedEvent(UUID eventId, long timestampMillis, TransferObject reference,
            String acceptanceSha256) {}

    public record TerminalEvent(int state, UUID eventId, long timestampMillis, TransferObject reference,
            Optional<HistoricalOwner> successor) {
        public TerminalEvent(int state, UUID eventId, long timestampMillis, TransferObject reference) {
            this(state, eventId, timestampMillis, reference, Optional.empty());
        }
    }

    public record AcceptedRecord(HistoricalOwner owner, Owner subject, String originalKeySha256,
            String originalScopedRequestSha256, String sqlAdmissionSha256, Optional<String> assignmentStatementSha256,
            boolean explicitKey, long retentionMillis, AcceptedEvent accepted, Optional<TerminalEvent> terminal) {
        public Optional<Instant> replayValidThrough() {
            return terminal.map(event -> Instant.ofEpochMilli(Math.addExact(event.timestampMillis(), retentionMillis)));
        }
    }

    static AcceptedRecord decode(ByteString bytes, long maximumEventBytes) throws IOException {
        if (bytes.isEmpty() || bytes.size() > MAX_RECORD || maximumEventBytes <= 0
                || maximumEventBytes > Integer.MAX_VALUE) throw invalid();
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            String query = text(in, AnchorIdentity.MAX_ID_UTF8_BYTES, false);
            AnchorIdentity.requireOrdinaryExecution(query);
            // Only the execution ID is scope-checked in a retained DDL owner.
            // Historical process names keep the original 4096-byte text limit.
            var owner = new HistoricalOwner(query, text(in, MAX_OWNER_BYTES, false),
                    text(in, MAX_OWNER_BYTES, false), positive(in),
                    hash(in), positive(in));
            var subject = new Owner(text(in, MAX_SQL_OWNER_BYTES, true), text(in, MAX_SQL_OWNER_BYTES, true));
            String key = hash(in);
            String request = hash(in);
            String admission = hash(in);
            Optional<String> statement = flag(in) ? Optional.of(hash(in)) : Optional.empty();
            boolean explicit = flag(in);
            long retention = positive(in);
            var accepted = new AcceptedEvent(eventId(in), nonnegative(in), reference(in, maximumEventBytes), hash(in));
            Optional<TerminalEvent> terminal = Optional.empty();
            int terminalKind = in.readUnsignedByte();
            if (terminalKind > 2) throw invalid();
            if (terminalKind != 0) {
                Optional<HistoricalOwner> successor = Optional.empty();
                if (terminalKind == 2) {
                    var next = new HistoricalOwner(text(in, AnchorIdentity.MAX_ID_UTF8_BYTES, false),
                            text(in, MAX_OWNER_BYTES, false), text(in, MAX_OWNER_BYTES, false), positive(in),
                            hash(in), positive(in));
                    if (!explicit || statement.isPresent() || !query.equals(next.queryId())
                            || owner.originalFence() >= next.originalFence()) throw invalid();
                    successor = Optional.of(next);
                }
                int state = in.readUnsignedByte();
                if (state < 1 || state > 3) throw invalid();
                var event = new TerminalEvent(state, eventId(in), nonnegative(in),
                        reference(in, maximumEventBytes), successor);
                if (event.eventId().equals(accepted.eventId())
                        || event.timestampMillis() < accepted.timestampMillis()
                        || event.timestampMillis() > Long.MAX_VALUE - retention) {
                    throw invalid();
                }
                terminal = Optional.of(event);
            }
            if (in.read() != -1) throw invalid();
            return new AcceptedRecord(owner, subject, key, request, admission, statement, explicit, retention, accepted,
                    terminal);
        } catch (IllegalArgumentException | ArithmeticException e) {
            throw new IOException("Invalid original retained query journal", e);
        }
    }

    static void requireEvents(AcceptedRecord record, QueryJournalAcceptedEvent accepted,
            Optional<QueryJournalTerminalEvent> terminal, long max) throws IOException {
        var original = record.accepted();
        if (!accepted.hasTimestampMs() || accepted.getTimestampMs() != original.timestampMillis()
                || !eventMatches(accepted.getEventId(), original.eventId())
                || !SourceAuthorityChecks.digestMatches(original.acceptanceSha256(),
                        accepted.getOriginalEventAcceptanceSha256())
                || !original.reference().equals(TransferObject.decode(
                        accepted.getCanonicalImmutableRef().toByteArray(), max))
                || terminal.isPresent() != record.terminal().isPresent()) throw invalid();
        if (terminal.isPresent()) {
            var event = terminal.get();
            var old = record.terminal().orElseThrow();
            if (event.getStateValue() != old.state() || !event.hasTimestampMs()
                    || event.getTimestampMs() != old.timestampMillis()
                    || !eventMatches(event.getEventId(), old.eventId())
                    || !old.reference().equals(TransferObject.decode(
                            event.getCanonicalImmutableRef().toByteArray(), max))) {
                throw invalid();
            }
        }
    }

    private static boolean eventMatches(ByteString value, UUID id) {
        return value.equals(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array()));
    }

    private static TransferObject reference(DataInputStream in, long max) throws IOException {
        var reference = TransferObject.read(in);
        if (reference.revision().sizeBytes() > max) throw invalid();
        SourceCatalogIntentCodec.digestBytes(reference.revision().scopeSha256());
        SourceCatalogIntentCodec.digestBytes(reference.contentSha256());
        return reference;
    }

    private static UUID eventId(DataInputStream in) throws IOException {
        var value = new UUID(in.readLong(), in.readLong());
        if (value.getMostSignificantBits() == 0 && value.getLeastSignificantBits() == 0) throw invalid();
        return value;
    }

    private static long positive(DataInputStream in) throws IOException {
        long value = in.readLong();
        if (value <= 0) throw invalid();
        return value;
    }

    private static long nonnegative(DataInputStream in) throws IOException {
        long value = in.readLong();
        if (value < 0) throw invalid();
        return value;
    }

    private static boolean flag(DataInputStream in) throws IOException {
        int value = in.readUnsignedByte();
        if (value > 1) throw invalid();
        return value == 1;
    }

    private static String hash(DataInputStream in) throws IOException {
        String value = HexFormat.of().formatHex(exact(in, HASH_BYTES));
        SourceCatalogIntentCodec.digestBytes(value);
        return value;
    }

    private static String text(DataInputStream in, int max, boolean sqlOwner) throws IOException {
        int size = in.readUnsignedShort();
        if (size == 0 || size > max) throw invalid();
        String value = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(exact(in, size))).toString();
        if (value.isBlank() || value.indexOf(0) >= 0 || (sqlOwner && value.length() > 512)) throw invalid();
        return value;
    }

    private static byte[] exact(DataInputStream in, int size) throws IOException {
        byte[] value = in.readNBytes(size);
        if (value.length != size) throw new EOFException();
        return value;
    }

    private static IOException invalid() { return new IOException("Invalid original retained query journal"); }
}
