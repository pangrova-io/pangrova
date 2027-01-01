package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.QualityScheduleAudit.Original;
import org.pangrova.metastore.client.QualityScheduleAudit.Report;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceQualityAuditOutcome;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class QualityScheduleAuditTest {
    private static final UUID TABLE = UUID.fromString("01234567-89ab-cdef-0123-456789abcdef");
    private static final Instant AT = Instant.ofEpochSecond(9);
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);
    private static final ReadRoute ROUTE = ReadRoute.getDefaultInstance();
    private static final CoordinatorProcessFence HOLDER = CoordinatorProcessFence.newBuilder()
            .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("one").setIncarnation("registration"))
            .setGeneration(7).setToken(9).build();
    private static final CurrentCoordinatorEnrollment ENROLLMENT = CurrentCoordinatorEnrollment.newBuilder()
            .setIdentity(HOLDER.getIdentity()).setEnrollmentRevision(3)
            .setCertificateSha256(bytes("01".repeat(32))).build();
    private static final Original INTENT = new Original(13, "tenant", TABLE, 5, AT, Report.UNCONFIRMED);

    @Test
    void rustVectorBindsEnrollmentTermAndOccurrence() {
        var request = INTENT.request(ROUTE, HOLDER, ENROLLMENT, DEADLINE);
        assertEquals(46, request.getQualityAudit().getKind());
        assertEquals(bytes("d144e02c971a71b78d6bad2de168551e999050577ae4ca38e649a56fd70a5635"),
                request.getOperationId());
        assertEquals(bytes("5302828b8674c91f2453d1b5c465520046912b7de0e597b8d0edabee2699c882"),
                request.getIntentSha256());
        assertThrows(IllegalArgumentException.class, () -> INTENT.request(ROUTE, HOLDER,
                ENROLLMENT.toBuilder().clearIdentity().build(), DEADLINE));
        assertThrows(IllegalArgumentException.class, () ->
                new Original(13, "tenant", TABLE, 5, AT.plusNanos(1), Report.REJECTED)
                        .request(ROUTE, HOLDER, ENROLLMENT, DEADLINE));
    }

    @Test
    void rejectsAlteredOrExpiredEvidenceEvenWhenTheOperationMatches() {
        var request = INTENT.request(ROUTE, HOLDER, ENROLLMENT, DEADLINE);
        var fact = SourceQualityAuditOutcome.newBuilder().setRuleId(5).setEpoch(13).setScheduledEpochSecond(9)
                .setObserved(10).setReport(2).setEvidenceRevision(8)
                .setObservedAt(MetaWireCodec.encodeInstant(AT.plusSeconds(1)))
                .setOccurrenceSha256(bytes(SourceIssuerIntentCodec.scheduledRunKey("tenant", 5, AT))).build();
        var receipt = SourceAuthorityMutationReceipt.newBuilder().setQualityAudit(fact)
                .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(9)
                .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256()).build();
        assertEquals(QualityScheduleAudit.Observation.FINISHED, INTENT.checked(request, receipt).observation());
        for (var changed : List.of(fact.toBuilder().setRuleId(6), fact.toBuilder().setEpoch(14),
                fact.toBuilder().setScheduledEpochSecond(10), fact.toBuilder().setReport(3),
                fact.toBuilder().setEvidenceRevision(9), fact.toBuilder().setEvidenceRevision(4),
                fact.toBuilder().clearOccurrenceSha256(), fact.toBuilder().setObserved(11),
                fact.toBuilder().setObservedAt(MetaWireCodec.encodeInstant(DEADLINE)),
                fact.toBuilder().setObservedAt(MetaWireCodec.encodeInstant(AT.minusSeconds(1))))) {
            assertThrows(StatusRuntimeException.class, () -> INTENT.checked(request,
                    receipt.toBuilder().setQualityAudit(changed).build()));
        }
    }

    private static ByteString bytes(String value) {
        return ByteString.copyFrom(HexFormat.of().parseHex(value));
    }
}
