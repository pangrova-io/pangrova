package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalFields;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.api.session.BranchSelection;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;

/** Coordinator payload bound to the canonical journal event by its immutable object reference. */
final class MetaQueryReceiptFrame {
    static final int MAX_BYTES = 128 * 1024;
    private static final int FORMAT = 0x50515201;
    private static final int INITIAL = 1;
    private static final int TERMINAL = 2;
    private static final int TERMINAL_WITH_EVIDENCE = 3;
    // Format, kind, result disposition, error presence and branch presence.
    private static final int TERMINAL_HEADER = Integer.BYTES + 4;

    static void requireBranchCapacity(DdlOwner owner, BranchSelection selection, int providerLimit) {
        int available = Math.min(providerLimit, MAX_BYTES) - QueryJournalIntentCodec.terminalEventSize(owner)
                - TERMINAL_HEADER - 2 * Integer.BYTES;
        int table = utf8Size(selection.table(), available);
        if (table > available || utf8Size(selection.branch(), available - table) > available - table) {
            throw new IllegalArgumentException("Branch selection exceeds the admitted query receipt limit");
        }
    }

    private MetaQueryReceiptFrame() {}

    static byte[] initial(EventFields event, String ticket) {
        return encode(event.canonicalBytes(), INITIAL, out -> {
            out.writeBoolean(ticket != null);
            if (ticket != null) out.write(ticketDigest(ticket));
        });
    }

    /** Enrich the exact terminal only when the entire private evidence fits the selected object budget. */
    static byte[] forPublication(TerminalFields event, QueryTerminalOutcome outcome, MetaQueryAudit audit,
            int providerLimit) {
        var receipt = forPublication(event, outcome, providerLimit);
        var proof = audit.encode(Math.min(providerLimit, MAX_BYTES) - receipt.length);
        if (proof.isEmpty()) return receipt;
        var payload = proof.orElseThrow();
        var content = Arrays.copyOf(receipt, receipt.length + payload.length);
        content[event.canonicalBytes().length + Integer.BYTES] = TERMINAL_WITH_EVIDENCE;
        System.arraycopy(payload, 0, content, receipt.length, payload.length);
        return content;
    }

    /** Keep a failure publishable under the policy observed when its admission was committed. */
    static byte[] forPublication(TerminalFields event, QueryTerminalOutcome outcome, int providerLimit) {
        int limit = Math.min(providerLimit, MAX_BYTES);
        var error = outcome.error();
        if (error != null) {
            int available = limit - QueryJournalIntentCodec.terminalEventSize(event.owner())
                    - TERMINAL_HEADER - 3 * Integer.BYTES;
            int code = utf8Size(error.errorCode(), available);
            int type = utf8Size(error.errorType(), available - code);
            int left = available - code - type;
            if (left < 0 || utf8Size(error.message(), left) > left) {
                String marker = "[diagnostic omitted]";
                var bounded = left >= marker.length()
                        ? new QueryFailure(error.errorCode(), error.errorType(), marker)
                        : new QueryFailure(null, null, marker);
                outcome = new QueryTerminalOutcome(ResultDisposition.NONE, bounded, null);
            }
        }
        byte[] content = terminal(event, outcome);
        if (content.length > limit) throw new IllegalArgumentException("Terminal event exceeds admission policy");
        return content;
    }

    private static int utf8Size(String value, int available) {
        if (value == null) return 0;
        if (value.length() > available || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            return MAX_BYTES + 1;
        }
        return value.getBytes(StandardCharsets.UTF_8).length;
    }

    static byte[] terminal(TerminalFields event, QueryTerminalOutcome outcome) {
        return encode(event.canonicalBytes(), TERMINAL, out -> {
            out.writeBoolean(outcome.resultDisposition() == ResultDisposition.UNAVAILABLE);
            var error = outcome.error();
            out.writeBoolean(error != null);
            if (error != null) {
                writeText(out, error.errorCode());
                writeText(out, error.errorType());
                writeText(out, error.message());
            }
            var selection = outcome.branchSelection();
            out.writeBoolean(selection != null);
            if (selection != null) {
                writeText(out, selection.table());
                writeText(out, selection.branch());
            }
        });
    }

    static void requireUnticketed(byte[] content, byte[] event) throws IOException {
        var in = open(content, event, INITIAL);
        if (flag(in)) throw new IOException("Unexpected ticket on internal query");
        requireEnd(in);
    }

    static boolean matches(byte[] content, byte[] event, String ticket) throws IOException {
        var in = open(content, event, INITIAL);
        byte[] digest = flag(in) ? new byte[32] : null;
        if (digest != null) in.readFully(digest);
        requireEnd(in);
        return digest != null && ticket != null && MessageDigest.isEqual(digest, ticketDigest(ticket));
    }

    static QueryTerminalOutcome outcome(byte[] content, byte[] event) throws IOException {
        return readTerminal(content, event).outcome();
    }

    record Terminal(QueryTerminalOutcome outcome, java.util.Optional<MetaQueryAudit> audit) {}

    static Terminal readTerminal(byte[] content, byte[] event) throws IOException {
        var offset = event.length + Integer.BYTES;
        boolean hasEvidence = content.length > offset && content[offset] == TERMINAL_WITH_EVIDENCE;
        var in = open(content, event, hasEvidence ? TERMINAL_WITH_EVIDENCE : TERMINAL);
        var disposition = flag(in) ? ResultDisposition.UNAVAILABLE : ResultDisposition.NONE;
        var error = flag(in) ? new QueryFailure(readText(in), readText(in), readText(in)) : null;
        BranchSelection branch = null;
        if (flag(in)) {
            var table = readText(in);
            if (table == null) throw new IOException("Missing branch table");
            branch = new BranchSelection(table, readText(in));
        }
        var audit = hasEvidence ? java.util.Optional.of(MetaQueryAudit.decode(in.readAllBytes()))
                : java.util.Optional.<MetaQueryAudit>empty();
        requireEnd(in);
        return new Terminal(new QueryTerminalOutcome(disposition, error, branch), audit);
    }

    private static byte[] ticketDigest(String ticket) {
        return Sha256Digests.sha256().digest(ticket.getBytes(StandardCharsets.UTF_8));
    }

    @FunctionalInterface
    private interface Payload {
        void write(DataOutputStream out) throws IOException;
    }

    private static byte[] encode(byte[] event, int kind, Payload payload) {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.write(event);
            out.writeInt(FORMAT);
            out.writeByte(kind);
            payload.write(out);
            if (bytes.size() > MAX_BYTES) throw new IllegalArgumentException("Oversized query receipt");
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static DataInputStream open(byte[] content, byte[] event, int kind) throws IOException {
        if (content.length > MAX_BYTES || content.length < event.length
                || !Arrays.equals(content, 0, event.length, event, 0, event.length)) {
            throw new IOException("Receipt differs from the selected journal event");
        }
        var in = new DataInputStream(new ByteArrayInputStream(content, event.length, content.length - event.length));
        if (in.readInt() != FORMAT || in.readUnsignedByte() != kind) {
            throw new IOException("Unsupported query receipt frame");
        }
        return in;
    }

    private static boolean flag(DataInputStream in) throws IOException {
        return switch (in.readUnsignedByte()) {
            case 0 -> false;
            case 1 -> true;
            default -> throw new IOException("Invalid query receipt flag");
        };
    }

    private static void requireEnd(DataInputStream in) throws IOException {
        if (in.read() != -1) throw new IOException("Trailing query receipt bytes");
    }

    private static void writeText(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        if (value.length() > MAX_BYTES || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid query receipt text");
        }
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        if (out.size() + Integer.BYTES + bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Oversized query receipt text");
        }
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readText(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length == -1) return null;
        if (length < 0 || length > in.available()) throw new IOException("Invalid query receipt text length");
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(in.readNBytes(length))).toString();
    }
}
