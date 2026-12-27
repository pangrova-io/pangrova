package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.IntentEnvelope;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks the exact bytes delivered over gRPC independently of the request builder. */
final class IntentEnvelopeAssertions {
    private IntentEnvelopeAssertions() {}

    static void assertEnvelope(IntentEnvelope envelope, int kind, ByteString body, ByteString operationDigest) {
        assertEnvelope(envelope, kind, body);
        assertNotEquals(operationDigest, envelope.getIntentSha256());
    }

    static void assertEnvelope(IntentEnvelope envelope, int kind, ByteString body) {
        assertTrue(envelope.hasSchemaVersion());
        assertEquals(1, envelope.getSchemaVersion());
        assertTrue(envelope.hasKind());
        assertEquals(kind, envelope.getKind());
        assertEquals(body, envelope.getCanonicalOriginalBody());
        assertTrue(envelope.hasIntentSha256());
        assertEquals(ByteString.copyFrom(Sha256Digests.sha256().digest(body.toByteArray())),
                envelope.getIntentSha256());
    }
}
