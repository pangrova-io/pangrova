package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.api.session.BranchSelection;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class MetaQueryReceiptFrameTest {
    private static final DdlOwner OWNER = new DdlOwner(new ExecutionAnchor("q-1", "coordinator", "process", 5,
            Instant.ofEpochSecond(1), Instant.ofEpochSecond(100)), "04".repeat(32), 6);
    private static final UUID ACCEPTED_ID = new UUID(21, 22);
    private static final String ADMISSION = "0a".repeat(32);
    private static final String ACCEPTANCE = QueryJournalIntentCodec.eventAcceptanceSha256(ADMISSION, ACCEPTED_ID);
    private static final EventFields ACCEPTED = new EventFields(OWNER, new Owner("tenant", "writer"),
            "07".repeat(32), "09".repeat(32), ADMISSION, Optional.empty(), true, 600_000,
            ACCEPTED_ID, 11_000, ACCEPTANCE);
    private static final int HEADER_BYTES = Integer.BYTES + Byte.BYTES;
    private static final QueryTerminalOutcome NONE = new QueryTerminalOutcome(ResultDisposition.NONE, null, null);

    @Test
    void missingTicketNeverAuthorizesRecovery() throws IOException {
        var frame = MetaQueryReceiptFrame.initial(ACCEPTED, null);
        var event = ACCEPTED.canonicalBytes();
        assertArrayEquals(event, Arrays.copyOf(frame, event.length));
        assertEquals(event.length + HEADER_BYTES + 1, frame.length);
        assertFalse(MetaQueryReceiptFrame.matches(frame, event, null));
        assertFalse(MetaQueryReceiptFrame.matches(frame, event, ""));
        assertFalse(MetaQueryReceiptFrame.matches(frame, event, "another-ticket"));
    }

    @Test
    void initialFrameKeepsOnlyTheExactTicketDigest() throws Exception {
        String ticket = "opaque-receipt-" + "5a".repeat(32);
        var frame = MetaQueryReceiptFrame.initial(ACCEPTED, ticket);
        var event = ACCEPTED.canonicalBytes();
        var expected = MessageDigest.getInstance("SHA-256").digest(ticket.getBytes(StandardCharsets.UTF_8));
        assertArrayEquals(event, Arrays.copyOf(frame, event.length));
        assertEquals(event.length + HEADER_BYTES + 1 + expected.length, frame.length);
        assertArrayEquals(expected, Arrays.copyOfRange(frame, frame.length - expected.length, frame.length));
        assertTrue(MetaQueryReceiptFrame.matches(frame, event, ticket));
        assertFalse(MetaQueryReceiptFrame.matches(frame, event, null));
        assertFalse(MetaQueryReceiptFrame.matches(frame, event, ticket + " "));
        frame[frame.length - 1] ^= 1;
        assertFalse(MetaQueryReceiptFrame.matches(frame, event, ticket));
    }

    @Test
    void initialRejectsForeignEventWrongFormatInvalidFlagsAndTrailingOrMissingBytes() {
        var event = ACCEPTED.canonicalBytes();
        var frame = MetaQueryReceiptFrame.initial(ACCEPTED, "ticket");
        for (int offset : new int[] {0, event.length - 1, event.length, event.length + Integer.BYTES,
                event.length + HEADER_BYTES}) {
            var changed = frame.clone();
            changed[offset] ^= 2;
            assertThrows(IOException.class, () -> MetaQueryReceiptFrame.matches(changed, event, "ticket"));
        }
        for (int length : new int[] {event.length - 1, event.length, frame.length - 1, frame.length + 1}) {
            var changed = Arrays.copyOf(frame, length);
            assertThrows(IOException.class, () -> MetaQueryReceiptFrame.matches(changed, event, "ticket"));
        }
        assertThrows(IOException.class, () -> MetaQueryReceiptFrame.outcome(frame, event));
    }

    @Test
    void finishedAndCancelledRemainBoundToTheirOwnCanonicalTerminal() throws IOException {
        var cancelled = terminal(TerminalState.CANCELLED);
        var finished = terminal(TerminalState.FINISHED);
        assertRoundTrip(finished, NONE);
        assertRoundTrip(finished, new QueryTerminalOutcome(ResultDisposition.UNAVAILABLE, null, null));
        assertRoundTrip(cancelled, NONE);
        var frame = MetaQueryReceiptFrame.terminal(cancelled, NONE);
        assertThrows(IOException.class, () -> MetaQueryReceiptFrame.outcome(frame, finished.canonicalBytes()));
        assertThrows(IOException.class,
                () -> MetaQueryReceiptFrame.matches(frame, cancelled.canonicalBytes(), "ticket"));
    }

    @Test
    void failedRetainsNullableDiagnosticsAndSuccessfulBranchChangesRetainResets() throws IOException {
        var failed = terminal(TerminalState.FAILED);
        assertRoundTrip(failed, new QueryTerminalOutcome(ResultDisposition.NONE,
                new QueryFailure("EXECUTION_FAILED", "USER_ERROR", "无法访问表 🚀"), null));
        assertRoundTrip(failed, new QueryTerminalOutcome(ResultDisposition.NONE,
                new QueryFailure(null, "", null), null));
        var finished = terminal(TerminalState.FINISHED);
        assertRoundTrip(finished, new QueryTerminalOutcome(ResultDisposition.NONE, null,
                new BranchSelection("db.sales", "release/一")));
        assertRoundTrip(finished, new QueryTerminalOutcome(ResultDisposition.NONE, null,
                new BranchSelection("db.sales", null)));
    }

    @Test
    void terminalRejectsMalformedFlagsBranchLengthUtf8AndTrailingData() {
        var finished = terminal(TerminalState.FINISHED);
        var event = finished.canonicalBytes();
        var frame = MetaQueryReceiptFrame.terminal(finished, new QueryTerminalOutcome(
                ResultDisposition.NONE, null, new BranchSelection("db.table", "main")));
        int flags = event.length + HEADER_BYTES;
        for (int index = flags; index < flags + 3; index++) {
            var changed = frame.clone();
            changed[index] = 2;
            assertThrows(IOException.class, () -> MetaQueryReceiptFrame.outcome(changed, event));
        }
        int tableLength = flags + 3;
        for (int length : new int[] {-2, -1, Integer.MAX_VALUE}) {
            var changed = frame.clone();
            ByteBuffer.wrap(changed).putInt(tableLength, length);
            assertThrows(IOException.class, () -> MetaQueryReceiptFrame.outcome(changed, event));
        }
        var malformed = frame.clone();
        malformed[tableLength + Integer.BYTES] = (byte) 0xff;
        assertThrows(IOException.class, () -> MetaQueryReceiptFrame.outcome(malformed, event));
        for (int length : new int[] {frame.length - 1, frame.length + 1}) {
            assertThrows(IOException.class, () -> MetaQueryReceiptFrame.outcome(Arrays.copyOf(frame, length), event));
        }
        assertThrows(IllegalArgumentException.class,
                () -> MetaQueryReceiptFrame.terminal(terminal(TerminalState.FAILED), failure("\ud800")));
    }

    @Test
    void terminalBoundsTheWholeFrameInUtf8Bytes() throws IOException {
        var failed = terminal(TerminalState.FAILED);
        int overhead = MetaQueryReceiptFrame.terminal(failed, failure("")).length;
        String message = "a".repeat(MetaQueryReceiptFrame.MAX_BYTES - overhead);
        var exact = MetaQueryReceiptFrame.terminal(failed, failure(message));
        assertEquals(MetaQueryReceiptFrame.MAX_BYTES, exact.length);
        assertEquals(failure(message), MetaQueryReceiptFrame.outcome(exact, failed.canonicalBytes()));
        assertThrows(IllegalArgumentException.class,
                () -> MetaQueryReceiptFrame.terminal(failed, failure(message + "a")));
        assertThrows(IllegalArgumentException.class, () -> MetaQueryReceiptFrame.terminal(failed,
                failure("界".repeat(message.length() / 3 + 1))));
        // Add one byte to the message and move the final absent-branch flag.
        // All fields still parse, so only the whole-frame limit can reject it.
        var oversized = Arrays.copyOf(exact, exact.length + 1);
        int messageLength = overhead - Byte.BYTES - Integer.BYTES;
        ByteBuffer.wrap(oversized).putInt(messageLength, message.length() + 1);
        oversized[exact.length - 1] = 'a';
        assertThrows(IOException.class, () -> MetaQueryReceiptFrame.outcome(oversized, failed.canonicalBytes()));
    }

    @Test
    void admittedLimitBoundsDiagnosticsWithoutChangingTheOriginalFailure() throws IOException {
        var failed = terminal(TerminalState.FAILED);
        var event = failed.canonicalBytes();
        int limit = MetaQueryReceiptFrame.initial(ACCEPTED, null).length;
        var marker = failure("[diagnostic omitted]");
        for (String message : new String[] {"界".repeat(limit), "x".repeat(MetaQueryReceiptFrame.MAX_BYTES), "\ud800"}) {
            var original = failure(message);
            byte[] data = MetaQueryReceiptFrame.forPublication(failed, original, limit);
            assertTrue(data.length <= limit);
            assertEquals(marker, MetaQueryReceiptFrame.outcome(data, event));
            assertEquals(message, original.error().message());
            assertArrayEquals(data, MetaQueryReceiptFrame.forPublication(failed, original, limit));
        }
        var hugeCode = new QueryFailure("x".repeat(limit), "TYPE", "message");
        var malformed = new QueryTerminalOutcome(ResultDisposition.NONE, hugeCode, null);
        var data = MetaQueryReceiptFrame.forPublication(failed, malformed, limit);
        assertEquals(new QueryFailure(null, null, "[diagnostic omitted]"),
                MetaQueryReceiptFrame.outcome(data, event).error());
        var normal = failure("正常");
        var exact = MetaQueryReceiptFrame.terminal(failed, normal);
        assertArrayEquals(exact, MetaQueryReceiptFrame.forPublication(failed, normal, exact.length));
    }

    @Test
    void branchNeedsRoomForTheExactTerminalIncludingUtf8AndNullableReset() {
        var event = terminal(TerminalState.FINISHED);
        for (var name : new String[] {null, "发布/一"}) {
            var branch = new BranchSelection("sales.订单", name);
            var outcome = new QueryTerminalOutcome(ResultDisposition.NONE, null, branch);
            int exact = MetaQueryReceiptFrame.terminal(event, outcome).length;
            MetaQueryReceiptFrame.requireBranchCapacity(OWNER, branch, exact);
            assertThrows(IllegalArgumentException.class,
                    () -> MetaQueryReceiptFrame.requireBranchCapacity(OWNER, branch, exact - 1));
        }
    }

    @Test
    void evidenceFitsOnlyAsAWholeAndCannotDisplaceABranchOrChangeTheReceipt() throws IOException {
        var event = terminal(TerminalState.FINISHED);
        var canonical = event.canonicalBytes();
        var outcome = new QueryTerminalOutcome(ResultDisposition.NONE, null, new BranchSelection("lake.t", "v2"));
        var audit = new MetaQueryAudit("SET [redacted]", 4, 2L, 1L, null, 0L, 19, Instant.ofEpochMilli(45), null);
        var plain = MetaQueryReceiptFrame.terminal(event, outcome);
        var complete = MetaQueryReceiptFrame.forPublication(event, outcome, audit, MetaQueryReceiptFrame.MAX_BYTES);
        assertTrue(complete.length > plain.length);
        assertArrayEquals(complete, MetaQueryReceiptFrame.forPublication(event, outcome, audit, complete.length));
        for (int max : new int[] {plain.length, complete.length - 1}) {
            var full = MetaQueryReceiptFrame.forPublication(event, outcome, audit, max);
            assertArrayEquals(plain, full);
            assertTrue(MetaQueryReceiptFrame.readTerminal(full, canonical).audit().isEmpty());
            assertEquals(outcome, MetaQueryReceiptFrame.outcome(full, canonical));
        }
        assertEquals(audit, MetaQueryReceiptFrame.readTerminal(complete, canonical).audit().orElseThrow());
        assertEquals(outcome, MetaQueryReceiptFrame.outcome(complete, canonical));
        for (int length : new int[] {plain.length, complete.length - 1, complete.length + 1}) {
            assertThrows(IOException.class,
                    () -> MetaQueryReceiptFrame.readTerminal(Arrays.copyOf(complete, length), canonical));
        }
        var wrong = terminal(TerminalState.CANCELLED);
        assertThrows(IOException.class, () -> MetaQueryReceiptFrame.readTerminal(complete, wrong.canonicalBytes()));
    }

    private static TerminalFields terminal(TerminalState state) {
        return new TerminalFields(OWNER, state, new UUID(31, 32), 12_000, ACCEPTANCE);
    }

    private static QueryTerminalOutcome failure(String message) {
        return new QueryTerminalOutcome(ResultDisposition.NONE, new QueryFailure("FAIL", "QUERY", message), null);
    }

    private static void assertRoundTrip(TerminalFields event, QueryTerminalOutcome outcome) throws IOException {
        var frame = MetaQueryReceiptFrame.terminal(event, outcome);
        var canonical = event.canonicalBytes();
        assertArrayEquals(canonical, Arrays.copyOf(frame, canonical.length));
        assertEquals(outcome, MetaQueryReceiptFrame.outcome(frame, canonical));
    }
}
