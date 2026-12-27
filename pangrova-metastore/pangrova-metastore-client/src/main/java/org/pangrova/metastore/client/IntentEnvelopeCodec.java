package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.protocol.meta.v1.IntentEnvelope;
import org.pangrova.protocol.meta.v1.QueryJournalAction;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

/** Encodes the canonical body and its digest. The request carries the separate operation digest. */
final class IntentEnvelopeCodec {
    private IntentEnvelopeCodec() {}

    static IntentEnvelope source(EncodedIntent intent) {
        return source(intent.discriminator(), intent.canonicalOriginalBody());
    }

    static IntentEnvelope source(int kind, ByteString body) {
        var action = SourceIntentKind.forNumber(kind);
        if (action == null || action == SourceIntentKind.SOURCE_INTENT_KIND_UNSPECIFIED) {
            throw new IllegalArgumentException("Unknown source intent kind");
        }
        return encode(kind, body);
    }

    static IntentEnvelope journal(QueryJournalAction action, ByteString body) {
        if (action == null || action == QueryJournalAction.UNRECOGNIZED
                || action == QueryJournalAction.QUERY_JOURNAL_ACTION_UNSPECIFIED
                || body.isEmpty() || Byte.toUnsignedInt(body.byteAt(0)) != action.getNumber()) {
            throw new IllegalArgumentException("Invalid journal intent kind");
        }
        return encode(action.getNumber(), body);
    }

    private static IntentEnvelope encode(int kind, ByteString body) {
        if (body.isEmpty()) throw new IllegalArgumentException("Missing canonical intent body");
        var digest = Sha256Digests.sha256();
        for (var buffer : body.asReadOnlyByteBufferList()) {
            digest.update(buffer);
        }
        return IntentEnvelope.newBuilder().setCanonicalOriginalBody(body)
                .setSchemaVersion(1).setKind(kind).setIntentSha256(ByteString.copyFrom(digest.digest())).build();
    }
}
