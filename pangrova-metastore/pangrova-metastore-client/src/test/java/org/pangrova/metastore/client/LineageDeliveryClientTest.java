package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.LineageDeliveryClient.Change;
import org.pangrova.metastore.client.LineageDeliveryClient.Event;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceLineageDeliveryOutcome;

import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LineageDeliveryClientTest {
    private static final Event START = new Event("ns", "q", false, ByteString.copyFromUtf8("fact"));
    private static final Change CLAIM = new Change(START, 2, 5, 30_000);
    private static final UUID ATTEMPT = UUID.fromString("01234567-89ab-cdef-0123-456789abcdef");
    private static final CurrentCoordinatorEnrollment ACTOR = CurrentCoordinatorEnrollment.newBuilder()
            .setCertificateSha256(ByteString.copyFrom(HexFormat.of().parseHex("01".repeat(32))))
            .setEnrollmentRevision(3).build();

    @Test
    void rustClaimVectorBindsExactStreamIdentityRevisionAndTerm() {
        var request = CLAIM.request(ReadRoute.getDefaultInstance(), ACTOR, Instant.ofEpochSecond(100), ATTEMPT);
        assertEquals(48, request.getLineageDelivery().getKind());
        assertEquals("e9657c0dd5ee342d916f7f43c6ddcbafafdf71ad3861362fca4857134740d40b",
                HexFormat.of().formatHex(request.getIntentSha256().toByteArray()));
        assertEquals("a574f78821141cb9c4c978dcd975ea503e810b4d5c8e387774a6aa48aebac797",
                HexFormat.of().formatHex(START.identity().toByteArray()));
        assertThrows(IllegalArgumentException.class, () -> new Change(START, 2, 5, 300_001));
        assertThrows(IllegalArgumentException.class, () -> new Change(START, 2, 0, 5));
    }

    @Test
    void neverSendsFromAnUnrelatedReceipt() {
        var cap = Duration.ofSeconds(5);
        var deadline = MetaCallDeadline.absoluteAfter(cap);
        var workflow = MetaCallDeadline.start(deadline, cap);
        var request = CLAIM.request(ReadRoute.getDefaultInstance(), ACTOR, deadline, ATTEMPT);
        var proof = SourceLineageDeliveryOutcome.newBuilder().setAction(2).setEventSha256(START.identity())
                .setPayloadSha256(START.digest()).setClaimRevision(8)
                .setClaimExpiresAt(MetaWireCodec.encodeInstant(deadline)).build();
        var receipt = SourceAuthorityMutationReceipt.newBuilder().setAppliedRevision(8)
                .setIntentSha256(request.getIntentSha256()).setOperationId(request.getOperationId())
                .setOriginalDeadline(request.getAbsoluteDeadline()).setLineageDelivery(proof).build();
        assertEquals(8, CLAIM.check(request, receipt, workflow));
        for (var changed : List.of(proof.toBuilder().setAction(3), proof.toBuilder().clearClaimExpiresAt(),
                proof.toBuilder().setClaimRevision(7), proof.toBuilder().clearPayloadSha256(),
                proof.toBuilder().clearEventSha256())) {
            assertThrows(StatusRuntimeException.class, () -> CLAIM.check(request,
                    receipt.toBuilder().setLineageDelivery(changed).build(), workflow));
        }
    }
}
