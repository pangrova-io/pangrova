package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.SecurityAuditClient.Event;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadSecurityAuditRequest;
import org.pangrova.protocol.meta.v1.SecurityAuditPage;
import org.pangrova.protocol.meta.v1.SecurityAuditRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SecurityAuditClientTest {
    private static final Event EVENT = new Event("a", Instant.ofEpochSecond(5, 33), "ACCESS_DENIED", "u",
            ByteString.copyFromUtf8("abc"));

    @Test
    void originalAndBodyBindTheExactEventAndCoordinator() {
        var hex = HexFormat.of();
        var actor = CurrentCoordinatorEnrollment.newBuilder()
                .setCertificateSha256(ByteString.copyFrom(hex.parseHex("01".repeat(32))))
                .setEnrollmentRevision(3).build();
        var request = EVENT.request(ReadRoute.getDefaultInstance(), actor, Instant.ofEpochSecond(100),
                UUID.fromString("01234567-89ab-cdef-0123-456789abcdef"));
        assertEquals(52, request.getSecurityAudit().getKind());
        assertEquals("d6aade2010c29c77582751724ff647a01024e4dce4d3171a87f2d001e430c9ca",
                hex.formatHex(EVENT.digest().toByteArray()));
        assertEquals("94cb48a7de94ef6e965bd299741772d8139eaa9ddfd5aedd1057a348fea01b2c",
                hex.formatHex(request.getIntentSha256().toByteArray()));
    }

    @Test
    void rejectsChangedCriteriaStaleCursorFutureRowsAndAlteredBody() {
        var now = Instant.now();
        var deadline = now.plusSeconds(4);
        var request = ReadSecurityAuditRequest.newBuilder().setRoute(ReadRoute.getDefaultInstance())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setLimit(2).setPrincipal("u").build();
        var row = SecurityAuditRecord.newBuilder().setRevision(5).setEventId(EVENT.id())
                .setEventType(EVENT.type()).setPrincipal(EVENT.principal()).setAt(MetaWireCodec.encodeInstant(EVENT.at()))
                .setFrozenBody(EVENT.body()).setEventSha256(EVENT.digest()).build();
        var page = SecurityAuditPage.newBuilder().setSelection(request)
                .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(6)).setAtRevision(6)
                .setObservedAt(MetaWireCodec.encodeInstant(now)).setObservationExpiresAt(request.getAbsoluteDeadline())
                .addEvents(row).build();
        var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(4));
        assertEquals(List.of(EVENT), SecurityAuditClient.checked(request, page, workflow));
        for (var malformed : List.of(page.toBuilder().setAtRevision(5), page.toBuilder().setNext(ByteString.EMPTY)
                .setSelection(request.toBuilder().setPrincipal("v")), page.toBuilder().addEvents(row),
                page.toBuilder().setEvents(0, row.toBuilder().setRevision(7)),
                page.toBuilder().setEvents(0, row.toBuilder().setFrozenBody(ByteString.copyFromUtf8("xyz"))),
                page.toBuilder().setNext(ByteString.copyFromUtf8("bad")))) {
            assertThrows(StatusRuntimeException.class,
                    () -> SecurityAuditClient.checked(request, malformed.build(), workflow));
        }
    }
}
