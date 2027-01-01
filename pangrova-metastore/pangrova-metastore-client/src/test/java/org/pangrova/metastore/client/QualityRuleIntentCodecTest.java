package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Action;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Create;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Drop;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Intent;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Severity;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceQualityRuleOutcome;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class QualityRuleIntentCodecTest {
    private static final ReadRoute ROUTE = ReadRoute.getDefaultInstance();
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);
    private static final UUID TABLE = UUID.fromString("01234567-89ab-cdef-0123-456789abcdef");
    private static final Scope SCOPE = new Scope("tenant", "alice", 7, "lake", "inc-lake", "sales", "orders", TABLE);
    private static final Create CREATE = new Create("positive", "id > 0", Severity.ERROR,
            Optional.of("positive id"), Optional.of("0 0 1 * * ?"));
    private static final Drop DROP = new Drop("positive", 42);

    @Test
    void createAndDropBindTheSameNativeTableUnderDistinctOriginalOperations() {
        verify(CREATE, "da54fefd1e11d7f8b15a21635dc28dbfce464f4b644da696c9c57116b06df102",
                "62d1213e7cb5eec66d7a83e90b7d029fa87ac4b40b75c806199e4b3d5a4510ce",
                "218de21a21a486be38eef0293ba230062f235d1d723e7bffaf516173db5a4087");
        verify(DROP, "515dc275cad90e11351f6cb4470ff9576eccb614b92390b5eb0b11ed804debdc",
                "705568eeb8efb7a725160e6692169030c22bfc0d6367d5ae52900873dfbf7195",
                "db228543b1835ccd9b4993a765ea54acbc3589b4f0ad5c0fc10641fa8994f73f");
        var original = intent(DROP);
        var other = new Intent(original.owner(), original.acceptanceSha256(),
                new Scope("tenant", "alice", 7, "lake", "new-inc", "sales", "orders", TABLE), DROP);
        var request = QualityRuleIntentCodec.request(ROUTE, original, DEADLINE);
        for (var changed : List.of(other, intent(new Drop("positive", 43)))) {
            var conflict = QualityRuleIntentCodec.request(ROUTE, changed, DEADLINE);
            assertEquals(request.getOperationId(), conflict.getOperationId());
            assertNotEquals(request.getIntentSha256(), conflict.getIntentSha256());
            assertNotEquals(original.statementSha256(), changed.statementSha256());
        }
    }

    private static void verify(Action action, String operation, String statement, String expectedIntent) {
        var original = intent(action);
        var request = QualityRuleIntentCodec.request(ROUTE, original, DEADLINE);
        assertEquals(44, request.getQualityRule().getKind());
        assertEquals(1, request.getQualityRule().getSchemaVersion());
        assertEquals(ByteString.copyFrom(HexFormat.of().parseHex(operation)), request.getOperationId());
        assertEquals(statement, original.statementSha256());
        assertEquals(ByteString.copyFrom(HexFormat.of().parseHex(expectedIntent)), request.getIntentSha256());
    }

    @Test
    void rejectsChangedRuleIdentityActionRevisionAndTime() {
        for (var original : List.of(intent(CREATE), intent(DROP))) {
            var request = QualityRuleIntentCodec.request(ROUTE, original, DEADLINE);
            long ruleId = original.action() instanceof Drop ? 42 : 50;
            var result = SourceQualityRuleOutcome.newBuilder().setAction(original.action().tag()).setRuleId(ruleId)
                    .setCommittedAt(MetaWireCodec.encodeInstant(DEADLINE.minusSeconds(1))).build();
            var receipt = SourceAuthorityMutationReceipt.newBuilder().setQualityRule(result)
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(50)
                    .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256()).build();
            assertEquals(receipt, QualityRuleIntentCodec.checked(request, original, receipt));
            for (var changed : List.of(receipt.toBuilder().setAppliedRevision(42),
                    receipt.toBuilder().setAppliedRevision(-1), receipt.toBuilder().clearQualityRule(),
                    receipt.toBuilder().setQualityRule(result.toBuilder().setAction(3 - result.getAction())),
                    receipt.toBuilder().setQualityRule(result.toBuilder().setRuleId(ruleId + 1)),
                    receipt.toBuilder().setQualityRule(result.toBuilder().clearCommittedAt()),
                    receipt.toBuilder().setQualityRule(result.toBuilder().setCommittedAt(
                            MetaWireCodec.encodeInstant(DEADLINE.plusSeconds(1)))),
                    receipt.toBuilder().setQualityRule(result.toBuilder().setCommittedAt(
                            MetaWireCodec.encodeInstant(DEADLINE.minusNanos(1)))))) {
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> QualityRuleIntentCodec.checked(request, original, changed.build()));
                assertEquals(Status.Code.DATA_LOSS, failure.getStatus().getCode());
            }
        }
    }

    @Test
    void distinguishesUtf16LimitsFromEncodedBytesAndRejectsUnsafeNames() {
        var full = new Create("😀".repeat(256), "😀".repeat(1024), Severity.INFO,
                Optional.of("文".repeat(1024)), Optional.of("a".repeat(128)));
        QualityRuleIntentCodec.request(ROUTE, intent(full), DEADLINE);
        for (String name : List.of(" ", "\u0085", "\u00a0", "*", "a\0", "a\t", "a\177", full.name() + "x", "\ud800")) {
            assertThrows(IllegalArgumentException.class, () -> new Drop(name, 1));
        }
        assertThrows(IllegalArgumentException.class, () -> new Drop("rule", 0));
        assertThrows(IllegalArgumentException.class,
                () -> new Create("rule", full.expression() + "x", Severity.INFO, Optional.empty(), Optional.empty()));
        assertThrows(IllegalArgumentException.class,
                () -> new Create("rule", "x", Severity.INFO, Optional.of("😀".repeat(513)), Optional.empty()));
        assertThrows(IllegalArgumentException.class,
                () -> new Create("rule", "x", Severity.INFO, Optional.empty(), Optional.of("a".repeat(129))));
        assertThrows(IllegalArgumentException.class,
                () -> new Scope("t", "alice", 1, "lake", "*", "sales", "orders", TABLE));
        assertThrows(IllegalArgumentException.class,
                () -> new Scope("t", "alice", 1, "lake", "inc", "s", "orders", new UUID(0, 0)));
        assertThrows(IllegalArgumentException.class,
                () -> new Scope("文".repeat(86), "alice", 1, "lake", "inc", "s", "orders", TABLE));
    }

    private static Intent intent(Action action) {
        var owner = new DdlOwner(new ExecutionAnchor("quality", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        return new Intent(owner, "21".repeat(32), SCOPE, action);
    }
}
