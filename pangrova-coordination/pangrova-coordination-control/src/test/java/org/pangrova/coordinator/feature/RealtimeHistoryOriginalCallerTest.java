package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.query.api.commit.WriteCommitReceipt;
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
        var receipt = new WriteCommitReceipt("commit-execution", "tenant", "lake", "raw.events",
                RealtimeCdcOutputHandle.MODE, 2, Sha256Digests.sha256Hex("commit"), WriteCommitState.COMMITTED,
                now.toEpochMilli(), false, true, original, null);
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
