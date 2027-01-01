package org.pangrova.coordinator.file.importing;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.coordinator.scheduler.contract.ManagedFilePreparationTransport;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Stage abort cannot bypass an unresolved original multipart cleanup or forget its object. */
class StageImportCleanupPendingTest {
    private static final Instant NOW = Instant.ofEpochSecond(10);

    @Test
    void unresolvedOriginalMultipartBlocksAbortWithoutInventingCleanupReceipts() throws Exception {
        var fixture = fixture(false);
        assertThatThrownBy(() -> fixture.dispatcher().cleanupPending(
                fixture.manifest(), fixture.actor(), fixture.anchor()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Managed multipart cleanup outcome is not established");
        assertThat(fixture.joined()).isEqualTo(1);
        assertThat(fixture.pending()).isTrue();
        assertThat(fixture.aborted()).isFalse();
    }

    @Test
    void exactOriginalCleanupDrainsPendingMultipartBeforeAnyAbort() throws Exception {
        var fixture = fixture(true);
        fixture.dispatcher().cleanupPending(fixture.manifest(), fixture.actor(), fixture.anchor());
        assertThat(fixture.joined()).isEqualTo(1);
        assertThat(fixture.pending()).isFalse();
        assertThat(fixture.aborted()).isFalse();
    }

    private static Fixture fixture(boolean resolvesOnJoin) {
        var user = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"), Instant.EPOCH);
        var target = new StageImportJobStore.Destination("00000000-0000-4000-8000-000000000001",
                new StageImportRows.Target("catalog", "schema", "table", "file"),
                "physical", "catalog-incarnation", 1, 3);
        var submission = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, target, "b".repeat(64),
                StagePublicationMode.GOVERNED_CONTENT, StageSourceSelection.discoverCurrent(List.of("source.bin")));
        var source = new StageImportManifest.Source("source.bin", "version", "etag", 5);
        var manifest = submission.manifest(Instant.EPOCH, List.of(source));
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(),
                new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), 5),
                manifest.backendSha256(), "application/octet-stream");
        var anchor = new ExecutionAnchor(submission.executionId(), "coordinator", "incarnation", 1,
                NOW, NOW.plusSeconds(600));
        var pending = new AtomicBoolean(true);
        var joined = new AtomicInteger();
        var aborted = new AtomicBoolean();
        var imports = port(StageImportPublication.class, (proxy, method, args) -> switch (method.getName()) {
            case "pendingMultipart" -> pending.get()
                    ? List.of(new StageImportStore.PendingMultipart(source.sha256(),
                            new ManagedBlobStorage.MultipartHandle(receipt.object(), manifest.backendSha256(),
                                    "upload-1")))
                    : List.of();
            case "abort" -> {
                aborted.set(true);
                throw new AssertionError("Stage abort must wait for exact original multipart cleanup");
            }
            default -> throw new AssertionError(method.getName());
        });
        var journal = port(StageImportPreparationDispatcher.PreparationJournal.class,
                (proxy, method, args) -> switch (method.getName()) {
                    case "reserve" -> new StageImportAccess.Ticket("A".repeat(43));
                    case "joined" -> {
                        var request = (StageImportAccess.Request) args[0];
                        var result = (byte[]) args[1];
                        assertThat(request.sourceSha256()).isEqualTo(source.sha256());
                        assertThat(result).isNotEmpty();
                        joined.incrementAndGet();
                        if (resolvesOnJoin) pending.set(false);
                        yield null;
                    }
                    default -> throw new AssertionError(method.getName());
                });
        var registry = port(WorkerRegistry.class, (proxy, method, args) -> {
            if ("register".equals(method.getName())) return null;
            throw new AssertionError(method.getName());
        });
        var workers = new org.pangrova.coordinator.worker.WorkerManager(registry);
        workers.registerWorker(worker(manifest));
        var transport = new ManagedFilePreparationTransport() {
            @Override public SourcePreparationResult prepareManagedFile(PrepareStageImportRequest request,
                    Target target) {
                return SourcePreparationResult.newBuilder().setIoJoined(true).build();
            }

            @Override public CompletableFuture<SchedulerCancelResult> recoverTaskDrain(TaskStateEvent issued) {
                throw new AssertionError("No predecessor is used by this cleanup test");
            }
        };
        var dispatcher = new StageImportPreparationDispatcher(imports, workers, transport, () -> 7L,
                Optional.empty(), journal);
        return new Fixture(dispatcher, manifest, user, anchor, pending, joined, aborted);
    }

    private static WorkerInfo worker(StageImportManifest manifest) {
        var capability = new StagePreparationCapability(StagePublicationMode.GOVERNED_CONTENT,
                manifest.backendSha256(), 1024, Set.of("application/octet-stream"));
        return new WorkerInfo("stage-cleanup-worker", "worker.test", 8080, 0, 0, HealthState.ACTIVE,
                MemoryPressure.NONE, 0, 0, 2L * 1024 * 1024, Instant.now(), 0, null, 2, null, List.of(), null,
                TestWorkerInfoBuilder.canonicalInventory(), 9443,
                TestWorkerInfoBuilder.executionIdentity("stage-cleanup-worker"), null, false, capability);
    }

    private static <T> T port(Class<T> type, java.lang.reflect.InvocationHandler handler) {
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private record Fixture(StageImportPreparationDispatcher dispatcher, StageImportManifest manifest,
            UserIdentity actor, ExecutionAnchor anchor, AtomicBoolean pendingState, AtomicInteger joinedState,
            AtomicBoolean abortedState) {
        boolean pending() { return pendingState.get(); }
        int joined() { return joinedState.get(); }
        boolean aborted() { return abortedState.get(); }
    }
}
