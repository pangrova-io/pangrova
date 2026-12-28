package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.QualityResultAuthorityClient.Intent;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceObjectTransfer.ProviderActor;
import org.pangrova.metastore.client.SourceObjectTransfer.Reserve;
import org.pangrova.metastore.client.SourceObjectTransfer.Start;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceQualityResultOutcome;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class QualityResultIntentCodecTest {
    private static final String EVENT = "4b0ad8fe8907ec2ec28882fb6f6be664bc893068c07c42913ab31aef034a7964";
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);
    private static final ReadRoute ROUTE = ReadRoute.getDefaultInstance();

    private static Intent intent(String source) {
        var owner = new DdlOwner(new ExecutionAnchor("run", "coordinator", "process", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "01".repeat(32), 1);
        var scope = new Scope("tenant", "alice", 5, "lake", "deployment", "raw", "orders",
                UUID.fromString("03030303-0303-0303-0303-030303030303"));
        var digest = "05".repeat(32);
        var key = "root/governance/quality/" + EVENT + "/" + digest + ".bin";
        return new Intent(owner, "02".repeat(32), scope, 7,
                new ExactObjectRevision.Target(StorageType.S3, "04".repeat(32), key, 2048),
                digest, source, new ProviderActor("07".repeat(32), 4));
    }

    @Test
    void matchesRustManualOriginalAndKeepsTheEventBoundAcrossPhases() {
        assertEquals(EVENT, QualityResultAuthorityClient.eventSha256("tenant", "run", 7));
        var intent = intent("06".repeat(32));
        assertEquals("32a857a03b5b4fa5c021952513661846393768c5f9de70f910f1b8cce61202f5",
                QualityResultAuthorityClient.statementSha256(intent));
        var reserve = QualityResultIntentCodec.request(ROUTE, intent, new Reserve(), DEADLINE);
        var start = QualityResultIntentCodec.request(ROUTE, intent, new Start(), DEADLINE);
        assertEquals("3ddf08c4e015eea2f5a2cebf1ce23c5d1c31529288477c7fbc95c52dd01f32db",
                HexFormat.of().formatHex(reserve.getOperationId().toByteArray()));
        assertEquals("f5a3034a6cebe6327a76da7b62a72ef65d45076c8d7545c3e1dbf9e1bb4b14f2",
                HexFormat.of().formatHex(reserve.getIntentSha256().toByteArray()));
        assertEquals("e19bfe5478019e2dd35779f042760f0c073acd25faea3b6b63771218bc25f58e",
                HexFormat.of().formatHex(start.getOperationId().toByteArray()));
        assertEquals("283453676ed05b7af7d60b68f44d89a481e477d3fafc32d2890584b472d4dc7b",
                HexFormat.of().formatHex(start.getIntentSha256().toByteArray()));
        var changed = QualityResultIntentCodec.request(ROUTE, intent("08".repeat(32)), new Start(), DEADLINE);
        assertEquals(start.getOperationId(), changed.getOperationId());
        assertNotEquals(start.getIntentSha256(), changed.getIntentSha256());
    }

    @Test
    void refusesSubstitutedOrPrematureProof() {
        var original = intent("06".repeat(32));
        var phase = new Start();
        var request = QualityResultIntentCodec.request(ROUTE, original, phase, DEADLINE);
        var outcome = SourceQualityResultOutcome.newBuilder().setAction(2)
                .setEventSha256(ByteString.copyFrom(HexFormat.of().parseHex(EVENT)))
                .setContentSha256(ByteString.copyFrom(HexFormat.of().parseHex(original.contentSha256())))
                .setStartSha256(request.getIntentSha256()).build();
        var receipt = SourceAuthorityMutationReceipt.newBuilder().setQualityResult(outcome)
                .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(50)
                .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256()).build();
        assertEquals(receipt, QualityResultIntentCodec.checked(request, original, phase, receipt));
        for (var bad : List.of(outcome.toBuilder().clearStartSha256(),
                outcome.toBuilder().setAction(1),
                outcome.toBuilder().setStartSha256(outcome.getContentSha256()),
                outcome.toBuilder().setEventSha256(outcome.getContentSha256()),
                outcome.toBuilder().setContentSha256(outcome.getEventSha256()),
                outcome.toBuilder().setCommittedAt(request.getAbsoluteDeadline()))) {
            assertThrows(StatusRuntimeException.class, () -> QualityResultIntentCodec.checked(
                    request, original, phase, receipt.toBuilder().setQualityResult(bad).build()));
        }
    }
}
