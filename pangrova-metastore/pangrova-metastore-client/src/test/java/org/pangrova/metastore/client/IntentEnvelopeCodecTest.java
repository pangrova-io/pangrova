package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.QueryJournalAction;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;

final class IntentEnvelopeCodecTest {
    private static final ByteString BODY = ByteString.copyFromUtf8("a".repeat(256))
            .concat(ByteString.copyFromUtf8("b".repeat(256)));

    @Test
    void sourceTagsBindAllBodySegmentsAndExcludeJournalKinds() {
        for (int kind : List.of(22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 37, 40, 41, 42)) {
            IntentEnvelopeAssertions.assertEnvelope(IntentEnvelopeCodec.source(kind, BODY), kind, BODY);
        }
        for (int kind : List.of(-1, 0, 1, 11, 21, 32, 36, 38, 39, 43)) {
            assertThrows(IllegalArgumentException.class, () -> IntentEnvelopeCodec.source(kind, BODY));
        }
        assertThrows(IllegalArgumentException.class, () -> IntentEnvelopeCodec.source(22, ByteString.EMPTY));
    }

    @Test
    void journalKindMustMatchTheEncodedAction() {
        for (int kind = 1; kind <= 11; kind++) {
            var action = QueryJournalAction.forNumber(kind);
            var body = ByteString.copyFrom(new byte[]{(byte) kind}).concat(BODY);
            IntentEnvelopeAssertions.assertEnvelope(IntentEnvelopeCodec.journal(action, body), kind, body);
            assertThrows(IllegalArgumentException.class, () -> IntentEnvelopeCodec.journal(action, BODY));
        }
        for (int kind : List.of(0, 12, 22)) {
            var body = ByteString.copyFrom(new byte[]{(byte) kind});
            assertThrows(IllegalArgumentException.class,
                    () -> IntentEnvelopeCodec.journal(QueryJournalAction.forNumber(kind), body));
        }
        assertThrows(IllegalArgumentException.class,
                () -> IntentEnvelopeCodec.journal(QueryJournalAction.QUERY_JOURNAL_ACTION_START, ByteString.EMPTY));
    }
}
