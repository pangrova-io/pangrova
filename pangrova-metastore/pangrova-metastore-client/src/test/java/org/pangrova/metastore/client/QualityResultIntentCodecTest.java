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
    private static final String EVENT = "9a6aabafbd014ca0b747a268d13f337207cb07c6b7850550a6f30aef880c4fa1";
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);
    private static final ReadRoute ROUTE = ReadRoute.getDefaultInstance();

    private static Intent intent(String source) {
        var owner = new DdlOwner(new ExecutionAnchor("run", "coordinator", "process", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "01".repeat(32), 1);
        var scope = new Scope("tenant", "alice", 5, "lake", "deployment", "raw", "orders",
                UUID.fromString("03030303-0303-0303-0303-030303030303"));
        var digest = "05".repeat(32);
        var key = "root/governance/quality/" + EVENT + "/" + digest + ".bin";
        return new Intent(owner, "02".repeat(32), scope, 7, List.of(4L, 7L),
                new ExactObjectRevision.Target(StorageType.S3, "04".repeat(32), key, 2048),
                digest, source, new ProviderActor("07".repeat(32), 4), java.util.Optional.empty(), java.util.Optional.empty());
    }

    @Test
    void concurrentExecutionsCannotAliasDistinctAuthoritiesOrReplayAsNewResults() throws Exception {
        var writers = java.util.concurrent.Executors.newFixedThreadPool(4);
        try {
            var events = new java.util.HashSet<String>();
            var requests = new java.util.ArrayList<java.util.concurrent.Callable<String>>();
            for (int worker = 0; worker < 4; worker++) {
                for (int run = 0; run < 10; run++) {
                    String execution = "writer-" + worker + "-run-" + run;
                    requests.add(() -> QualityResultIntentCodec.eventSha256("tenant", execution, 7, List.of(4L, 7L)));
                }
            }
            for (var submitted : writers.invokeAll(requests)) events.add(submitted.get());
            assertEquals(40, events.size());
            var replay = new java.util.HashSet<String>();
            for (var repeated : writers.invokeAll(requests)) replay.add(repeated.get());
            assertEquals(events, replay);
            for (var foreign : List.of(
                    QualityResultIntentCodec.eventSha256("other", "writer-0-run-0", 7, List.of(4L, 7L)),
                    QualityResultIntentCodec.eventSha256("tenant", "writer-0-run-0", 8, List.of(4L, 7L)),
                    QualityResultIntentCodec.eventSha256("tenant", "writer-0-run-0", 7, List.of(4L)))) {
                org.junit.jupiter.api.Assertions.assertFalse(events.contains(foreign));
            }
        } finally {
            writers.shutdownNow();
            org.junit.jupiter.api.Assertions.assertTrue(writers.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @Test
    void rejectsPartialUnorderedAndOutOfRevisionSelections() {
        for (var ids : List.of(List.<Long>of(), List.of(0L), List.of(4L, 4L), List.of(5L, 4L), List.of(8L))) {
            assertThrows(IllegalArgumentException.class,
                    () -> QualityResultAuthorityClient.eventSha256("tenant", "run", 7, ids));
        }
        var tooMany = java.util.stream.LongStream.rangeClosed(1, 65).boxed().toList();
        assertThrows(IllegalArgumentException.class,
                () -> QualityResultAuthorityClient.eventSha256("tenant", "run", 65, tooMany));
        assertNotEquals(EVENT, QualityResultAuthorityClient.eventSha256("tenant", "run", 7, List.of(7L)));
        assertNotEquals(EVENT, QualityResultAuthorityClient.eventSha256("tenant", "run", 8, List.of(4L, 7L)));
    }

    @Test
    void matchesRustManualOriginalAndKeepsTheEventBoundAcrossPhases() {
        assertEquals(EVENT, QualityResultAuthorityClient.eventSha256("tenant", "run", 7, List.of(4L, 7L)));
        var intent = intent("06".repeat(32));
        assertEquals("5bac6aac4c9d12ac449a6a26e0ac2d00df326f1ad69c7de49a4a41df0b64e8aa",
                QualityResultAuthorityClient.statementSha256(intent));
        var reserve = QualityResultIntentCodec.request(ROUTE, intent, new Reserve(), DEADLINE);
        var start = QualityResultIntentCodec.request(ROUTE, intent, new Start(), DEADLINE);
        assertEquals("dd6ec30fa0fa8dc928ddcf3ae48746655cae45f25a6be9214d4d8847929fcc87",
                HexFormat.of().formatHex(reserve.getOperationId().toByteArray()));
        assertEquals("615c6e1dc76da3caf5a3a481235cb221a1fc065516c8965e97dfbdd34d01b8ee",
                HexFormat.of().formatHex(reserve.getIntentSha256().toByteArray()));
        assertEquals("93e2f3ae5852bdc34ad6f3f02fb98145306665980ad316e87bee4121707a74a8",
                HexFormat.of().formatHex(start.getOperationId().toByteArray()));
        assertEquals("72b1aaaea0763b7243a731a65014ca0c520de8185e9ea53e7696ce82c321d178",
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
        assertThrows(StatusRuntimeException.class, () -> QualityResultIntentCodec.checked(
                request, original, phase, receipt.toBuilder().setAppliedRevision(original.ruleRevision()).build()));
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
