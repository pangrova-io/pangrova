package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal.CdcEventProgress;
import org.pangrova.coordinator.feature.TrainingDatasetReadService.HistoryReceipt;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Normal compact receipt and role shape; not acceptance of a deployed Native release. */
class RealtimeHistoryOriginalCallerTest {
    @Test
    void selectsTheOriginalCommittedReceiptAndKeepsTheExplicitReadBudget() {
        var now = Instant.parse("2029-01-01T00:00:00Z");
        var source = new CdcSourceIncarnation("kafka", "history-source");
        var offsets = new CdcSourceCommitIdentity.OffsetRange("events", 0, 3, 5);
        var observed = new CdcCommitEventTimeEvidence("events", List.of(
                new CdcCommitEventTimeEvidence.RangeEvidence(offsets, 2, 0, 2, 0,
                        Optional.of(now), Optional.of(now))));
        var original = new CdcSourceCommitIdentity("stream", "checkpoint", List.of(offsets), Optional.of(observed),
                Optional.empty(), Optional.of(source));
        var receipt = new HistoryReceipt("tenant", new QualifiedTableName("lake", "raw", "events"), 2,
                new CdcWriteCheckpoint("commit-execution", Sha256Digests.sha256Hex("commit"),
                        WriteCommitState.COMMITTED, original));
        var session = new QuerySession("history-owner", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), now), "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var definition = new TrainingDatasetDefinitionValidator.SourceSelector(
                new QualifiedTableName("lake", "raw", "events"), "2");
        assertEquals(original, TrainingDatasetStatementService.requireOriginalHistoryReceipt(session, definition,
                receipt));
        var inventory = CapabilityInventory.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).build();
        var role = new TrainingDatasetReadService.HistoryReadRole(Sha256Digests.sha256Hex("local-shape"),
                java.util.HexFormat.of().formatHex(Sha256Digests.sha256().digest(inventory.toByteArray())),
                128L * 1024 * 1024);
        assertTrue(role.supports(inventory));
        assertEquals(128L * 1024 * 1024, role.grant().physicalReadBytes());
        assertEquals(NativeRealtimeHistoryReadCodec.MAX_DECODED_BYTES, role.grant().nativeMemoryBytes());
    }

    @Test
    void historyMetadataCannotReturnAfterRevocationOrReadBeforeAuthorization() {
        var steps = new ArrayList<String>();
        var allowed = new java.util.concurrent.atomic.AtomicBoolean(true);
        Runnable require = () -> {
            steps.add("authorize");
            if (!allowed.get()) throw new org.pangrova.security.api.exception.AuthorizationDeniedException("denied");
        };
        org.junit.jupiter.api.Assertions.assertThrows(org.pangrova.security.api.exception.AccessDeniedException.class,
                () -> CommittedEventHistory.authorizedMetadata(require, () -> {
                    steps.add("journal");
                    allowed.set(false);
                    return "committed";
                }));
        assertEquals(List.of("authorize", "journal", "authorize"), steps);
        steps.clear();
        org.junit.jupiter.api.Assertions.assertThrows(org.pangrova.security.api.exception.AccessDeniedException.class,
                () -> CommittedEventHistory.authorizedMetadata(require, () -> steps.add("journal")));
        assertEquals(List.of("authorize"), steps);
    }

    @Test
    void historyEnrollmentDoesNotDistinguishMissingFromForeignReceiptIdentities() {
        var caller = new QuerySession("pin", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var name = new QualifiedTableName("lake", "raw", "events");
        var source = new TrainingDatasetDefinitionValidator.SourceSelector(name, "2");
        var own = batch("first", 0, 1, "source", "tenant");
        assertEquals(own, TrainingDatasetStatementService.enrollmentReceipt(caller, source, "first",
                (session, table, id) -> {
                    assertEquals(caller, session);
                    assertEquals(name, table);
                    assertEquals("first", id);
                    return Optional.of(own);
                }));
        var missing = rejectedReceipt(caller, source, Optional.empty());
        assertEquals(missing, rejectedReceipt(caller, source,
                Optional.of(batch("first", 0, 1, "source", "other"))));
        assertEquals(missing, rejectedReceipt(caller, source,
                Optional.of(batch("different", 0, 1, "source", "tenant"))));
        assertEquals(missing, rejectedReceipt(caller,
                new TrainingDatasetDefinitionValidator.SourceSelector(name, "3"), Optional.of(own)));
        assertEquals(missing, rejectedReceipt(caller, new TrainingDatasetDefinitionValidator.SourceSelector(
                new QualifiedTableName("lake", "raw", "different"), "2"), Optional.of(own)));
    }

    private static String rejectedReceipt(QuerySession caller,
            TrainingDatasetDefinitionValidator.SourceSelector source, Optional<HistoryReceipt> observation) {
        return org.junit.jupiter.api.Assertions.assertThrows(org.pangrova.common.exception.PangrovaException.class,
                () -> TrainingDatasetStatementService.enrollmentReceipt(caller, source, "first",
                        (session, table, id) -> observation)).getMessage();
    }

    @Test
    void committedIntervalRequiresOnePhysicalSourceAndContiguousOffsetsEvenWithInterleavedPartitions() {
        var caller = new QuerySession("history-range", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var name = new QualifiedTableName("lake", "raw", "events");
        var first = batch("z", 0, 5, "source", "tenant");
        var second = batch("b", 1, 0, "source", "tenant");
        var last = batch("a", 0, 6, "source", "tenant");
        var valid = List.of(first, second, last);
        assertEquals(List.of("z", "b", "a"), verify(caller, name, valid).stream()
                .map(TrainingDatasetReadService.CommittedBatch::executionId).toList());
        for (var invalid : List.of(first, batch("a", 0, 7, "source", "tenant"),
                batch("a", 0, 4, "source", "tenant"), batch("a", 0, 6, "different", "tenant"),
                batch("a", 0, 6, "source", "other"))) {
            assertTrue(verify(caller, name, List.of(first, second, invalid)).isEmpty());
        }
        assertTrue(verify(caller, new QualifiedTableName("lake", "raw", "other"), valid).isEmpty());
    }

    @Test
    void controlsAdvanceCoverageOnlyAfterExactSourceAndTenantChecks() {
        var caller = new QuerySession("controls", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var name = new QualifiedTableName("lake", "raw", "events");
        var first = batch("first", 0, 0, "source", "tenant");
        var last = batch("last", 0, 2, "source", "tenant");
        var control = batch("control", 0, 1, "source", "tenant", true);
        assertTrue(verify(caller, name, List.of(control)).isEmpty());
        assertEquals(List.of("first"), verify(caller, name, List.of(first, control)).stream()
                .map(TrainingDatasetReadService.CommittedBatch::executionId).toList());
        assertEquals(List.of("first", "last"), verify(caller, name, List.of(first, control, last)).stream()
                .map(TrainingDatasetReadService.CommittedBatch::executionId).toList());
        for (var invalid : List.of(batch("control", 0, 1, "other", "tenant", true),
                batch("control", 0, 1, "source", "other", true),
                batch("control", 0, 3, "source", "tenant", true))) {
            assertTrue(verify(caller, name, List.of(first, invalid, last)).isEmpty());
        }
        var definition = new TrainingDatasetDefinitionValidator.SourceSelector(name, "2");
        org.junit.jupiter.api.Assertions.assertThrows(org.pangrova.common.exception.PangrovaException.class,
                () -> TrainingDatasetStatementService.requireOriginalHistoryReceipt(caller, definition, control));
    }

    @Test
    void progressRequiresTheOriginalBatchAndEveryTrailingControl() {
        var caller = new QuerySession("progress", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var name = new QualifiedTableName("lake", "raw", "events");
        var first = batch("first", 0, 0, "source", "tenant");
        var control = batch("control", 0, 1, "source", "tenant", true);
        var checkpoints = List.of(first, control).stream().map(HistoryReceipt::checkpoint).toList();
        var merged = new CdcEventProgress(checkpoints, 2, 1, 1, 84, 3, 1);
        var receipts = Map.of("first", first, "control", control);
        var actual = CommittedEventHistory.progress(caller, name, "stream", "checkpoint", merged,
                (session, table, id) -> Optional.ofNullable(receipts.get(id))).orElseThrow();
        assertEquals(new TrainingDatasetReadService.CommittedProgress(
                new TrainingDatasetReadService.CommittedBatch("first", 2), 1, 1, 84, 3, 1), actual);
        for (var invalid : List.of(batch("control", 0, 1, "source", "other", true),
                batch("control", 0, 1, "different", "tenant", true))) {
            assertTrue(CommittedEventHistory.progress(caller, name, "stream", "checkpoint", merged,
                    (session, table, id) -> Optional.of(id.equals("first") ? first : invalid)).isEmpty());
        }
        assertTrue(CommittedEventHistory.progress(caller, name, "stream", "checkpoint", merged,
                (session, table, id) -> Optional.of(first).filter(receipt -> receipt.checkpoint().queryId().equals(id))).isEmpty());
        var replaced = new CdcEventProgress(checkpoints, 3, 1, 1, 84, 3, 1);
        assertTrue(CommittedEventHistory.progress(caller, name, "stream", "checkpoint", replaced,
                (session, table, id) -> Optional.ofNullable(receipts.get(id))).isEmpty());
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new CdcEventProgress(checkpoints, 2, 2, 1, 84, 2, 0));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new CdcEventProgress(checkpoints, 2, 1, 1, 84, 3, 2));
    }

    private static List<TrainingDatasetReadService.CommittedBatch> verify(QuerySession caller, QualifiedTableName table,
            List<HistoryReceipt> receipts) {
        var selected = receipts.stream().map(HistoryReceipt::checkpoint).toList();
        return CommittedEventHistory.verify(caller, table, "stream", "checkpoint", selected,
                (session, target, id) -> receipts.stream().filter(receipt -> receipt.checkpoint().queryId().equals(id)).findFirst());
    }

    private static HistoryReceipt batch(String id, int partition, long start, String physical, String tenant) {
        return batch(id, partition, start, physical, tenant, false);
    }

    private static HistoryReceipt batch(String id, int partition, long start, String physical,
            String tenant, boolean controlOnly) {
        var range = new CdcSourceCommitIdentity.OffsetRange("events", partition, start, start + 1);
        int count = controlOnly ? 0 : 1;
        var evidence = new CdcCommitEventTimeEvidence("events", List.of(
                new CdcCommitEventTimeEvidence.RangeEvidence(range, 1, 1 - count, count, count,
                        Optional.empty(), Optional.empty())));
        var source = new CdcSourceCommitIdentity("stream", "checkpoint", List.of(range), Optional.of(evidence),
                Optional.empty(), Optional.of(new CdcSourceIncarnation("kafka", physical)));
        return new HistoryReceipt(tenant, new QualifiedTableName("lake", "raw", "events"), 2,
                new CdcWriteCheckpoint(id, Sha256Digests.sha256Hex(id), WriteCommitState.COMMITTED, source));
    }

    @Test
    void selectsAnIndependentlyQualifiedWorkerThatFitsTheOriginalHistoryGrant() {
        long mib = 1024L * 1024;
        var first = TestWorkerInfoBuilder.active("first", "host-a", 8080, 9090);
        var second = TestWorkerInfoBuilder.active("second", "host-b", 8081, 9091);
        var inventory = first.capabilityInventory();
        var role = new TrainingDatasetReadService.HistoryReadRole(Sha256Digests.sha256Hex("local-shape"),
                java.util.HexFormat.of().formatHex(Sha256Digests.sha256().digest(inventory.toByteArray())),
                128 * mib);
        var observed = new ArrayList<String>();
        var selector = new WorkerSelector() {
            @Override public WorkerInfo select(String tenant) { return selectMatching(tenant, candidate -> true); }

            @Override public WorkerInfo selectMatching(String tenant, Predicate<WorkerInfo> requirements) {
                assertEquals("tenant", tenant);
                return List.of(first, second).stream().filter(requirements).findFirst().orElseThrow(
                        () -> new NoAvailableWorkerException("No ordinary retained history Worker"));
            }

            @Override public StageResourceGrant computeResourceLimit(int parallelism, int stages, WorkerInfo worker) {
                observed.add(worker.workerId());
                return StageResourceGrant.newBuilder().setCpuSlots(1).setNativeMemoryBytes(
                        (worker == first ? 32 : 256) * mib).setShuffleBufferBytes(16 * mib)
                        .setObjectStoreReadBytes(128 * mib).build();
            }
        };
        var grant = role.grant();
        var selected = TrainingDatasetReadService.selectPageCandidate(selector, "tenant", grant.physicalReadBytes(),
                role::supports, candidate -> candidate.workerExecutionIdentity() != null,
                resource -> resource.getNativeMemoryBytes() >= grant.nativeMemoryBytes());
        assertEquals(second, selected);
        assertEquals(List.of("first", "second"), observed);
    }
}
