package org.pangrova.testing.integration.control.file;

import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.file.importing.FrozenStageNativeInput;
import org.pangrova.coordinator.file.importing.FrozenStageReadCoordinator;
import org.pangrova.coordinator.file.importing.FrozenStageReadIssuer;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageFrozenNativeOutputs;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadCommand;
import org.pangrova.protocol.stage.FrozenStageReadQualification;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.worker.copy.FrozenStageReadHandler;
import org.pangrova.worker.copy.StageFrozenFileReadback;
import org.pangrova.worker.copy.WorkerFrozenStageReadOwner;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.http.endpoint.FrozenStageReadResource;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.file.api.importing.FrozenStageFile;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual private orchestration, original joined SDK Worker evidence and existing durable intent. */
class StagePrivateOrchestrationIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    @TempDir Path directory;

    @Test
    void privateExactPollerJoinsEachActualSourceThenRetainsOneFrozenIntentWithoutChild() throws Exception {
        verifyPrivateExactReadback(directory, false, false, false, false, false);
    }

    @Test
    void writeClaimRetainsOriginalReadAndNeverCreatesASecondChild() throws Exception {
        verifyPrivateExactReadback(directory, true, false, false, false, false);
    }

    @Test
    void claimedChildCancelledBeforeAdmissionRecoversItsOriginalStageAbort() throws Exception {
        verifyPrivateExactReadback(directory, false, true, false, false, false);
    }

    @Test
    void originalReaderCanStopBeforeOpeningStorageWithoutAReadResult() throws Exception {
        verifyPrivateExactReadback(directory, false, false, true, false, false);
    }

    @Test
    void failedReadWithAnOpenedRangeJoinsItsOriginalStorageBeforeCancel() throws Exception {
        verifyPrivateExactReadback(directory, false, false, false, true, false);
    }

    @Test
    void missingOriginalStorageExitReceiptBlocksRetirementAfterOwnerChange() throws Exception {
        verifyPrivateExactReadback(directory, false, false, false, true, true);
    }

    private static void verifyPrivateExactReadback(Path directory, boolean claimChild,
            boolean cancelClaimBeforeAdmission, boolean stopBeforeStorage, boolean stopAfterRangeOpen,
            boolean loseStorageExitReceipt) throws Exception {
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider();
                var readWorker = TaskManager.forHttpWiringOnly(); var tls = new TestTlsAuthority(directory);
                var peer = new FrozenReadPeer(readWorker, tls);
                var db = new MetaExactIssuer(directory, StageExactJoinedTaskIntegrationTest.exactDestination(
                        http.location("incoming").profile().endpoint()), "worker", readWorker.workerExecutionIdentity().toProto(),
                        peer.server.getPort(), peer.server.getCopyTaskTlsPort())) {
            var incoming = http.location("incoming");
            var destination = StageExactJoinedTaskIntegrationTest.exactDestination(incoming.profile().endpoint());
            var accessor = uploader.accessor(incoming.profile());
            byte[] first = {7, 19, 31};
            byte[] second = {11, 23, 37};
            var originals = List.of(original(accessor, incoming, "a.bin", first),
                    original(accessor, incoming, "b.bin", second));
            var contents = Map.of(originals.get(0).sha256(), object(first), originals.get(1).sha256(), object(second));
            var opened = db.open(incoming.profile().name(), originals);
            var generations = StageExactIntentFixture.generations(directory.resolve("poller-keys"));
            var anchors = db.meta.anchors();
            var ownership = db.ownership();
            UUID id = opened.manifest().importId();
            StageImportStore.FrozenExactIntent frozen;
            try (var keys = generations.first()) {
                var store = db.meta.exactRole(destination, keys).publication();
                var prep = new StageImportJobService.Preparation() {
                    @Override public void recoverPredecessors(StageImportManifest m, UserIdentity actor,
                            ExecutionAnchor anchor) {
                        assertThat(db.role.journal().open(m, actor, anchor)).isEmpty();
                    }
                    @Override public void signalCancellation(StageImportManifest m, UserIdentity actor,
                            ExecutionAnchor anchor) { recoverPredecessors(m, actor, anchor); }
                    @Override public void cleanupPending(StageImportManifest m, UserIdentity actor,
                            ExecutionAnchor anchor) { throw new AssertionError("Exact is not governed cleanup"); }
                    @Override public StageImportManifest.VerifiedCopy prepare(StageImportManifest m,
                            StageImportManifest.Source source, UserIdentity actor, ExecutionAnchor anchor) {
                        throw new AssertionError("Exact must not enter governed copy");
                    }
                    @Override public ManagedFileRevision prepareExact(StageImportManifest m,
                            StageImportManifest.Source source, UserIdentity actor, ExecutionAnchor anchor) {
                        var issued = db.issue(m, anchor, source, contents.get(source.sha256()), 120_000, false);
                        assertThat(issued.seal().getAttempt().getControlEpoch())
                                .isEqualTo(db.meta.executionAuthorityEpoch());
                        assertThat(issued.attempt().request().attempt().controlEpoch())
                                .isEqualTo(issued.seal().getAttempt().getControlEpoch());
                        try {
                            StageExactJoinedTaskIntegrationTest.runActualJoinedSource(directory, db, http, incoming, issued,
                                    contents.get(source.sha256()), null);
                        } catch (Exception failure) {
                            throw new IllegalStateException(failure);
                        }
                        return store.requireJoinedExactFile(issued.attempt().request(), actor, anchor);
                    }
                };
                try (var service = privateService(db.role.jobs(), store, ownership, prep, keys)) {
                    assertThat(service.publicImportEnabled()).isFalse();
                    assertThatThrownBy(() -> service.describe(id, "tenant", USER))
                            .isInstanceOf(AccessDeniedException.class);
                    var owner = opened.owner();
                    var manifest = opened.manifest();
                    var altered = db.role.jobs().owned(id, owner).submission()
                            .manifest(manifest.discoveredAt().plusSeconds(1), originals);
                    assertThatThrownBy(() -> store.observeFrozenWriteTerminal(altered, USER, owner))
                            .isInstanceOf(AccessDeniedException.class);
                    service.recoverClaim(owner);
                    assertThat(store.observeFrozenWriteTerminal(manifest, USER, owner)).isEmpty();
                    assertThatThrownBy(() -> store.requireJoinedExactFiles(id, manifest.sha256(), USER, owner))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThat(service.pollOnce()).isOne();
                    assertThatThrownBy(() -> store.observeFrozenWriteTerminal(altered, USER, owner))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThat(store.observeJoinedExactFiles(id, opened.manifest().sha256(), USER, opened.owner()))
                            .hasSize(1);
                    assertThat(service.pollOnce()).isOne();
                    assertThat(store.observeJoinedExactFiles(id, opened.manifest().sha256(), USER, opened.owner()))
                            .hasSize(2);
                    int completedRequests = http.requestCount();
                    for (int page = 0; page < originals.size(); page++) {
                        var original = originals.get(page);
                        var rows = db.role.jobs().sources(id, "tenant", USER.principal(), page, 1).orElseThrow();
                        assertThat(rows.sources()).singleElement().satisfies(entry -> {
                            assertThat(entry.relativePath()).isEqualTo(original.relativePath());
                            assertThat(entry.sourceSha256()).isEqualTo(original.sha256());
                            assertThat(entry.contentSha256()).isEqualTo(contents.get(original.sha256()).checksum());
                            assertThat(entry.phase().name()).isEqualTo("JOINED");
                        });
                    }
                    assertThat(db.role.jobs().sources(id, "tenant", "other", 0, 1)).isEmpty();
                    assertThat(http.requestCount()).isEqualTo(completedRequests);
                    assertThat(service.pollOnce()).isOne();
                    assertThat(anchors.current(opened.manifest().executionId())).isEmpty();
                    assertThat(db.role.jobs().runnable(StagePublicationMode.EXACT_VERSIONED, 8)).isEmpty();
                    assertThat(db.role.jobs().runnable(StagePublicationMode.EXACT_VERSIONED, 8, true))
                            .containsExactly(id);
                    assertThatThrownBy(() -> db.role.jobs().runnable(StagePublicationMode.GOVERNED_CONTENT, 8, true))
                            .isInstanceOf(IllegalArgumentException.class);
                    assertThat(service.pollOnce()).isZero();
                    assertThat(http.requestCount()).isEqualTo(completedRequests);
                    var reader = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    frozen = store.requireFrozenExactIntent(id, opened.manifest().sha256(), USER, reader);
                    assertThat(db.role.jobs().owned(id, reader).terminal()).isEmpty();
                    assertThatThrownBy(() -> db.role.jobs().allowChildSubmission(id, reader))
                            .isInstanceOf(AccessDeniedException.class);
                    StageExactIntentFixture.assertNoChild(db, id, frozen, reader);
                    assertThat(ownership.release(reader)).isTrue();
                }
            }
            try (var keys = generations.second()) {
                var store = StageFrozenNativeOutputs.nativeOutputs(
                        db.meta.exactRole(destination, keys).publication());
                var recovered = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                assertThat(store.observeFrozenExactIntent(opened.manifest(), USER, recovered)).contains(frozen);
                String digest = opened.manifest().sha256();
                String source = originals.get(0).sha256();
                var selected = store.requireFrozenExactFile(id, digest, source, USER, recovered);
                assertThat(selected.locator().keyGeneration()).isEqualTo(frozen.rows().keyGeneration());
                assertThat(selected.rowManifestSha256()).isEqualTo(frozen.write().rowManifestSha256());
                assertThat(selected.childExecutionId()).isEqualTo(frozen.write().childExecutionId());
                var exact = uploader.accessor(destination.profile());
                var bytes = new ByteArrayOutputStream();
                var consumed = new java.util.concurrent.atomic.AtomicLong();
                assertThat(StageFrozenFileReadback.verify(selected,
                        () -> store.requireFrozenExactFile(id, digest, source, USER, recovered),
                        keys, destination, exact, consumed::addAndGet, () -> {}, 2, bytes)).isEqualTo(first.length);
                assertThat(bytes.toByteArray()).isEqualTo(first);
                assertThat(consumed.get()).isEqualTo(first.length);
                var different = store.requireFrozenExactFile(id, digest, originals.get(1).sha256(), USER, recovered);
                var roster = store.requireFrozenExactRoster(id, digest, USER, recovered);
                assertThat(roster).containsExactly(selected, different);
                java.util.function.Supplier<List<FrozenStageFile>> liveRoster =
                        () -> store.requireFrozenExactRoster(id, digest, USER, recovered);
                long combinedBytes = Math.addExact(selected.revision().object().size(),
                        different.revision().object().size());
                var charged = new java.util.concurrent.atomic.AtomicLong();
                assertThat(StageFrozenFileReadback.verifyRoster(roster, combinedBytes, liveRoster,
                        row -> store.requireFrozenExactFile(id, digest, row.sourceSha256(), USER, recovered),
                        keys, destination, exact, charged::addAndGet, () -> {}, 2)).isEqualTo(combinedBytes);
                assertThat(charged.get()).isEqualTo(combinedBytes);
                var observations = new java.util.concurrent.atomic.AtomicInteger();
                assertThatThrownBy(() -> StageFrozenFileReadback.verifyRoster(roster, combinedBytes,
                        () -> observations.getAndIncrement() == 0 ? liveRoster.get() : List.of(),
                        row -> store.requireFrozenExactFile(id, digest, row.sourceSha256(), USER, recovered),
                        keys, destination, exact, ignored -> {}, () -> {}, 2))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("complete current");
                assertThat(observations.get()).isEqualTo(2);
                var local = readWorker.workerExecutionIdentity();
                var clock = Clock.fixed(recovered.acquiredAt(), ZoneOffset.UTC);
                var providerOpens = new AtomicInteger();
                var claimJoins = new AtomicInteger();
                java.util.function.Function<FrozenStageReadIssuer.Issued, FrozenStageReadHandler>
                        readOwner = issued -> {
                            var original = issued.assignment();
                            var command = FrozenStageReadCommand.from(issued.event().context().eventId(), original);
                            var issue = originalIssue(original, command.issuanceEventId(), issued.event().workerId());
                            return new WorkerFrozenStageReadOwner(local, clock, destination, keys, () -> {
                                providerOpens.incrementAndGet();
                                try {
                                    return http.provider();
                                } catch (Exception unavailable) {
                                    throw new java.io.IOException("Fixture could not open exact storage", unavailable);
                                }
                            }, (certificate, locator) -> {
                                if (!locator.equals(command)) {
                                    throw new AccessDeniedException("Unissued FILE read locator");
                                }
                                return new WorkerFrozenStageReadOwner.Issued() {
                                    @Override public FrozenStageReadCommand command() { return command; }
                                    @Override public FrozenStageReadAssignment assignment() { return original; }
                                    @Override public void recordJoined(long bytes) {
                                        assertThat(claimJoins.get()).isOne();
                                        store.recordFrozenReadback(id, digest, issue, bytes, USER, recovered);
                                    }
                                    @Override public void recordStoppedBeforeStorage() {
                                        assertThat(providerOpens.get()).isZero();
                                        assertThat(claimJoins.get()).isOne();
                                        store.recordFrozenReadStoppedBeforeStorage(id, digest, issue, USER, recovered);
                                        store.recordFrozenReadStoppedBeforeStorage(id, digest, issue, USER, recovered);
                                    }
                                    @Override public void recordStoppedAfterStorageJoined() {
                                        assertThat(providerOpens.get()).isOne();
                                        assertThat(claimJoins.get()).isOne();
                                        if (loseStorageExitReceipt) {
                                            throw new IllegalStateException("Fixture loses the exit receipt before persistence");
                                        }
                                        store.recordFrozenReadStoppedAfterStorageJoined(
                                                id, digest, issue, USER, recovered);
                                        store.recordFrozenReadStoppedAfterStorageJoined(
                                                id, digest, issue, USER, recovered);
                                    }
                                    @Override public WorkerFrozenStageReadOwner.Claim claim() {
                                        assertThatThrownBy(() -> store.requireLiveFrozenRead(
                                                id, digest, issue, USER, recovered))
                                                .isInstanceOf(AccessDeniedException.class);
                                        var claimed = store.claimIssuedFrozenExactRoster(
                                                id, digest, issue, USER, recovered);
                                        assertThat(claimed).isEqualTo(roster);
                                        assertThatThrownBy(() -> store.abort(id, digest, USER, recovered))
                                                .isInstanceOf(IllegalStateException.class)
                                                .hasMessageContaining("Original frozen FILE read drain is not proved");
                                        assertThat(store.observeFrozenWriteTerminal(
                                                opened.manifest(), USER, recovered)).isEmpty();
                                        int beforeDuplicate = http.requestCount();
                                        assertThatThrownBy(() -> store.claimIssuedFrozenExactRoster(id, digest, issue,
                                                USER, recovered)).isInstanceOf(AccessDeniedException.class);
                                        assertThat(http.requestCount()).isEqualTo(beforeDuplicate);
                                        return new WorkerFrozenStageReadOwner.Claim() {
                                            @Override public FrozenStageReadAssignment currentAssignment() {
                                                if (stopBeforeStorage) {
                                                    throw new IllegalStateException("Fixture stops before storage");
                                                }
                                                if (stopAfterRangeOpen && http.requestCount() >= beforeDuplicate + 2) {
                                                    throw new IllegalStateException("Fixture stops inside the exact range");
                                                }
                                                store.requireLiveFrozenRead(id, digest, issue, USER, recovered);
                                                return original;
                                            }
                                            @Override public List<FrozenStageFile> currentRoster() {
                                                return store.requireIssuedFrozenExactRoster(
                                                        id, digest, issue, USER, recovered);
                                            }
                                            @Override public FrozenStageFile currentFile(FrozenStageFile expected) {
                                                return store.requireFrozenExactFile(id, digest, expected.sourceSha256(),
                                                        USER, recovered);
                                            }
                                            @Override public void close() { claimJoins.incrementAndGet(); }
                                        };
                                    }
                                };
                            }, 2);
                        };
                assertThat(store.observeFrozenRead(id, digest, USER, recovered))
                        .isInstanceOf(StageImportStore.FrozenReadObservation.Absent.class);
                assertThat(store.frozenReadMayRelease(id, digest, USER, recovered)).isTrue();
                assertThatThrownBy(() -> FrozenStageNativeInput.prepare(
                        store, opened.manifest(), USER, recovered, keys))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("joined FILE receipt");
                int requestsBeforeWorker = http.requestCount();
                var workers = db.meta.stageWorkers().getActiveWorkers();
                assertThat(workers).hasSize(1);
                var registered = workers.get(0);
                var acquired = readThroughPrivateListener(peer, registered, store, worker -> {
                    var inventory = worker.capabilityInventory();
                    var role = new FrozenStageReadQualification(destination.revisionScopeSha256(), "3".repeat(64),
                            Sha256Digests.sha256Hex(inventory.toByteArray()));
                    var installed = new FrozenStageReadIssuer.AcceptedWorker(worker.workerId(), local);
                    var issuer = new FrozenStageReadIssuer(store, clock);
                    assertThatThrownBy(() -> issuer.issue(opened.manifest(), USER, recovered, role, installed,
                            List.of(), db.meta.epoch(), combinedBytes)).isInstanceOf(IllegalStateException.class);
                    assertThatThrownBy(() -> issuer.issue(opened.manifest(), USER, recovered, role, installed,
                            List.of(worker), db.meta.epoch(), combinedBytes - 1)).isInstanceOf(IllegalStateException.class);
                    // A syntactically valid but different route epoch must fail before recording the event.
                    long epoch = db.meta.executionAuthorityEpoch();
                    assertThatThrownBy(() -> issuer.issue(opened.manifest(), USER, recovered, role, installed,
                            List.of(worker), epoch + 1, combinedBytes)).isInstanceOf(AccessDeniedException.class);
                    assertThat(store.observeFrozenRead(id, digest, USER, recovered))
                            .isInstanceOf(StageImportStore.FrozenReadObservation.Absent.class);
                    var issued = issuer.issue(opened.manifest(), USER, recovered, role, installed,
                            List.of(worker), epoch, combinedBytes);
                    assertThat(issued.assignment().seal().getAttempt().getControlEpoch()).isEqualTo(epoch);
                    var replay = issuer.issue(opened.manifest(), USER, recovered, role, installed,
                            List.of(worker), db.meta.epoch(), combinedBytes);
                    assertThat(replay.event().context()).isEqualTo(issued.event().context());
                    assertThat(replay.assignment()).isEqualTo(issued.assignment());
                    assertThat(store.observeFrozenRead(id, digest, USER, recovered))
                            .isEqualTo(new StageImportStore.FrozenReadObservation.Pending(
                                    issued.event().context().eventId(), worker.workerId()));
                    assertThat(store.frozenReadMayRelease(id, digest, USER, recovered)).isFalse();
                    assertRetirementGuard(store, id, digest, recovered, false);
                    assertThatThrownBy(() -> issuer.issue(opened.manifest(), USER, recovered, role, installed,
                            List.of(worker), db.meta.epoch(), combinedBytes + 1)).isInstanceOf(RuntimeException.class);
                    return issued;
                }, readOwner, stopBeforeStorage || stopAfterRangeOpen);
                if (stopBeforeStorage || stopAfterRangeOpen) {
                    var issuedId = acquired.original().event().context().eventId();
                    if (loseStorageExitReceipt) {
                        assertThat(ownership.release(recovered)).isTrue();
                        var successor = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                        assertThat(successor.fencingToken()).isGreaterThan(recovered.fencingToken());
                        assertThat(store.observeFrozenRead(id, digest, USER, successor))
                                .isEqualTo(new StageImportStore.FrozenReadObservation.Pending(issuedId, "worker"));
                        assertThat(store.frozenReadMayRelease(id, digest, USER, successor)).isFalse();
                        db.role.jobs().cancel(id, "tenant", USER);
                        assertThatThrownBy(() -> store.abort(id, digest, USER, successor))
                                .isInstanceOf(IllegalStateException.class)
                                .hasMessageContaining("Original frozen FILE read drain is not proved");
                        assertRetirementGuard(store, id, digest, successor, false);
                        StageExactIntentFixture.assertNoChild(db, id, frozen, successor);
                        assertThat(http.requestCount()).isEqualTo(requestsBeforeWorker + 2);
                        return;
                    }
                    var stopped = stopBeforeStorage
                            ? new StageImportStore.FrozenReadObservation.StoppedBeforeStorage(issuedId, "worker")
                            : new StageImportStore.FrozenReadObservation.StoppedAfterStorageJoined(issuedId, "worker");
                    assertThat(store.observeFrozenRead(id, digest, USER, recovered)).isEqualTo(stopped);
                    assertThat(store.frozenReadMayRelease(id, digest, USER, recovered)).isTrue();
                    assertThatThrownBy(() -> FrozenStageNativeInput.prepare(
                            store, opened.manifest(), USER, recovered, keys))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("joined FILE receipt");
                    StageExactIntentFixture.assertNoChild(db, id, frozen, recovered);
                    int expectedRequests = requestsBeforeWorker + (stopBeforeStorage ? 0 : 2);
                    assertThat(http.requestCount()).isEqualTo(expectedRequests);
                    // The transport has already unwound with an error. Only the persisted stop
                    // can release this original owner; a replacement must not claim the FILE again.
                    assertThat(ownership.release(recovered)).isTrue();
                    var successor = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    assertThat(successor.fencingToken()).isGreaterThan(recovered.fencingToken());
                    assertThat(store.observeFrozenRead(id, digest, USER, successor)).isEqualTo(stopped);
                    assertThat(store.frozenReadMayRelease(id, digest, USER, successor)).isTrue();
                    db.role.jobs().cancel(id, "tenant", USER);
                    assertThat(store.abort(id, digest, USER, successor).aborted()).isTrue();
                    StageExactIntentFixture.assertNoChild(db, id, frozen, successor);
                    assertThat(http.requestCount()).isEqualTo(expectedRequests);
                    return;
                }
                var readback = acquired.observation();
                var original = acquired.original().assignment();
                var issuanceContext = acquired.original().event().context();
                var issue = originalIssue(original, issuanceContext.eventId(), "worker");
                var command = FrozenStageReadCommand.from(issuanceContext.eventId(), original);
                assertThat(readback.issuanceEventId()).isEqualTo(command.issuanceEventId());
                assertThat(readback.admissionSha256()).isEqualTo(command.admissionSha256());
                assertThat(readback.verifiedBytes()).isEqualTo(combinedBytes);
                assertThat(providerOpens.get()).isOne();
                assertThat(claimJoins.get()).isOne();
                int checkedRequests = http.requestCount();
                assertThatThrownBy(() -> store.claimIssuedFrozenExactRoster(id, digest, issue, USER, recovered))
                        .isInstanceOf(AccessDeniedException.class);
                assertThat(http.requestCount()).isEqualTo(checkedRequests);
                var wrongWorkerIssue = originalIssue(original, issuanceContext.eventId(), "different-worker");
                assertThatThrownBy(() -> store.requireIssuedFrozenExactRoster(id, digest, wrongWorkerIssue,
                        USER, recovered)).isInstanceOf(AccessDeniedException.class);
                assertThat(http.requestCount()).isEqualTo(checkedRequests);
                assertThatThrownBy(() -> store.recordFrozenReadback(id, digest, issue,
                        readback.verifiedBytes() - 1, USER, recovered)).isInstanceOf(AccessDeniedException.class);
                assertThat(durableReadback(store, id, digest, recovered, issue)).contains(combinedBytes);
                assertThat(store.observeFrozenRead(id, digest, USER, recovered))
                        .isEqualTo(new StageImportStore.FrozenReadObservation.Joined(command.issuanceEventId(),
                                "worker", combinedBytes, selected.rowManifestSha256()));
                assertThat(store.frozenReadMayRelease(id, digest, USER, recovered)).isTrue();
                assertRetirementGuard(store, id, digest, recovered, true);
                store.recordFrozenReadback(id, digest, issue, readback.verifiedBytes(), USER, recovered);
                assertThat(durableReadback(store, id, digest, recovered, issue)).contains(combinedBytes);
                assertThatThrownBy(() -> store.requireLiveFrozenRead(id, digest, issue, USER, recovered))
                        .isInstanceOf(AccessDeniedException.class);
                assertThatThrownBy(() -> store.requireIssuedFrozenExactRoster(id, digest, issue, USER, recovered))
                        .isInstanceOf(AccessDeniedException.class);
                assertThat(http.requestCount()).isEqualTo(checkedRequests);
                var other = new WorkerExecutionIdentity(local.admissionDomainId(), UUID.randomUUID().toString());
                assertThatThrownBy(() -> StageFrozenFileReadback.verifyIssued(original, other, clock,
                        () -> { throw new AssertionError("Wrong Worker consulted authority"); }, liveRoster,
                        row -> { throw new AssertionError("Wrong Worker read FILE"); },
                        keys, destination, exact, ignored -> {}, 2))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("another Worker");
                var expired = Clock.fixed(Instant.ofEpochMilli(original.seal().getDeadlineEpochMs()), ZoneOffset.UTC);
                assertThatThrownBy(() -> StageFrozenFileReadback.verifyIssued(original, local, expired,
                        () -> { throw new AssertionError("Expired read consulted authority"); }, liveRoster,
                        row -> { throw new AssertionError("Expired read read FILE"); },
                        keys, destination, exact, ignored -> {}, 2))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("not current");

                assertThatThrownBy(() -> StageFrozenFileReadback.verifyRoster(List.of(selected), combinedBytes,
                        liveRoster,
                        row -> { throw new AssertionError("Partial roster reached point read"); },
                        keys, destination, exact, ignored -> {}, () -> {}, 2))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("complete current");
                assertThatThrownBy(() -> StageFrozenFileReadback.verifyRoster(roster, combinedBytes - 1,
                        () -> { throw new AssertionError("Oversized roster consulted roster authority"); },
                        row -> { throw new AssertionError("Oversized roster consulted authority"); },
                        keys, destination, exact, ignored -> {}, () -> {}, 2))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> StageFrozenFileReadback.verify(selected, () -> different, keys,
                        destination, exact, ignored -> {}, () -> {}, 2, new ByteArrayOutputStream()))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("selection retired");
                assertThat(http.requestCount()).isEqualTo(checkedRequests);
                var prep = new StageImportJobService.Preparation() {
                    @Override public void recoverPredecessors(StageImportManifest m, UserIdentity a,
                            ExecutionAnchor e) { throw new AssertionError("Frozen must not prepare"); }
                    @Override public void cleanupPending(StageImportManifest m, UserIdentity a,
                            ExecutionAnchor e) { throw new AssertionError("Frozen must not cleanup"); }
                    @Override public void signalCancellation(StageImportManifest m, UserIdentity a,
                            ExecutionAnchor e) { throw new AssertionError("Frozen must not signal Worker"); }
                    @Override public StageImportManifest.VerifiedCopy prepare(StageImportManifest m,
                            StageImportManifest.Source s, UserIdentity a, ExecutionAnchor e) {
                        throw new AssertionError("Frozen must not copy");
                    }
                };
                try (var service = privateService(db.role.jobs(), store, ownership, prep, keys)) {
                    service.recoverClaim(recovered);
                    assertThat(anchors.current(opened.manifest().executionId())).isEmpty();
                    int beforeStaleRead = http.requestCount();
                    assertThatThrownBy(() -> StageFrozenFileReadback.verify(selected,
                            () -> store.requireFrozenExactFile(id, digest, source, USER, recovered),
                            keys, destination, exact, ignored -> {}, () -> {}, 2, new ByteArrayOutputStream()))
                            .isInstanceOf(org.pangrova.query.api.exception.ExecutionOwnerLostException.class);
                    assertThat(http.requestCount()).isEqualTo(beforeStaleRead);
                    var successor = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    assertThat(successor.fencingToken()).isGreaterThan(recovered.fencingToken());
                    assertThat(store.observeFrozenRead(id, digest, USER, successor))
                            .isEqualTo(new StageImportStore.FrozenReadObservation.Joined(command.issuanceEventId(),
                                    "worker", combinedBytes, selected.rowManifestSha256()));
                    var nativeInput = FrozenStageNativeInput.prepare(
                            store, opened.manifest(), USER, successor, keys);
                    FrozenStagePlanAssertions.requireOneFileStage(nativeInput);
                    assertThat(store.observeCommittedFrozenWrite(id, digest, USER, successor)).isEmpty();
                    assertThatThrownBy(() -> store.requireStartedFrozenWrite(id, digest, USER, successor))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThat(nativeInput.binding()).isEqualTo(frozen.write());
                    assertThat(nativeInput.rows().sqlSha256()).isEqualTo(frozen.write().sqlSha256());
                    assertThat(nativeInput.rows().rows().stream().map(StageImportRows.FileRow::uri))
                            .containsExactly(selected.locator().uri(), different.locator().uri());
                    if (cancelClaimBeforeAdmission) {
                        store.claimFrozenNativeWrite(id, digest, nativeClaim(nativeInput, registered), USER, successor);
                        StageExactIntentFixture.assertNoChild(db, id, frozen, successor);
                    }
                    if (claimChild) {
                        verifyOriginalClaim(db, store, opened, successor, nativeInput, registered, uploader);
                        assertThat(ownership.release(successor)).isTrue();
                        return;
                    }
                    assertThat(ownership.release(successor)).isTrue();
                    service.cancelPrivateExact(id, "tenant", USER);
                    assertThat(db.role.jobs().find(id, "tenant", "alice").orElseThrow().cancelRequested()).isTrue();
                    assertThat(db.role.jobs().find(id, "tenant", "alice").orElseThrow().terminal()).isEmpty();
                    assertThat(service.pollOnce()).isZero();
                    var cancelledOwner = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    assertThatThrownBy(() -> store.requireFrozenExactFile(id, digest, source, USER, cancelledOwner))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThatThrownBy(() -> store.requireCurrentFrozenWrite(id, digest, USER, cancelledOwner))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThat(store.observeFrozenWriteTerminal(opened.manifest(), USER, cancelledOwner)).isEmpty();
                    assertThat(store.abort(id, digest, USER, cancelledOwner).aborted()).isTrue();
                    // STOP and the terminal state are one atomic Meta transition, not separate PG writes.
                    assertThat(db.role.jobs().owned(id, cancelledOwner).terminal()).contains(StageImportTerminal.ABORTED);
                    assertThat(ownership.release(cancelledOwner)).isTrue();
                    // A successor must recover the durable abort without reopening a FILE locator or the child.
                    var terminalOwner = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    assertThat(store.observeFrozenWriteTerminal(opened.manifest(), USER, terminalOwner))
                            .contains(StageImportTerminal.ABORTED);
                    service.recoverClaim(terminalOwner);
                    assertThat(db.role.jobs().find(id, "tenant", "alice").orElseThrow().terminal())
                            .contains(StageImportTerminal.ABORTED);
                    assertThat(anchors.current(opened.manifest().executionId())).isEmpty();
                    assertThat(anchors.current(frozen.write().childExecutionId())).isEmpty();
                    assertThat(http.requestCount()).isEqualTo(checkedRequests);
                }
            }
        }
    }

    private static StageImportStore.FrozenNativeClaim nativeClaim(FrozenStageNativeInput.Prepared input, WorkerInfo worker) {
        var binding = input.binding();
        return new StageImportStore.FrozenNativeClaim(binding.childExecutionId(), input.read().issued(),
                binding.rowManifestSha256(), input.outputInventory().expectedProjectionSha256(),
                input.binding().sqlSha256(), worker.workerId(),
                UUID.fromString(worker.workerExecutionIdentity().admissionDomainId()),
                UUID.fromString(worker.workerExecutionIdentity().incarnationId()),
                Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
    }

    private static void verifyOriginalClaim(MetaExactIssuer db, StageFrozenNativeOutputs store,
            MetaExactIssuer.Opened opened, ExecutionAnchor owner,
            FrozenStageNativeInput.Prepared input, WorkerInfo originalWorker,
            org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider provider) throws Exception {
        var id = opened.manifest().importId();
        var sha = opened.manifest().sha256();
        var binding = input.binding();
        var claim = nativeClaim(input, originalWorker);
        var wrong = new StageImportStore.FrozenNativeClaim(claim.childExecutionId(), UUID.randomUUID(),
                claim.rowManifestSha256(), claim.physicalProjectionSha256(),
                claim.qualificationSha256(), claim.workerId(),
                claim.workerAdmissionDomainId(), claim.workerIncarnationId(), claim.workerInventorySha256());
        assertThatThrownBy(() -> store.claimFrozenNativeWrite(id, sha, wrong, USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(store.observeFrozenNativeClaim(id, sha, USER, owner)).isEmpty();
        assertThat(store.claimFrozenNativeWrite(id, sha, claim, USER, owner)).isEqualTo(claim);
        assertThat(store.claimFrozenNativeWrite(id, sha, claim, USER, owner)).isEqualTo(claim);
        assertThatThrownBy(() -> store.claimFrozenNativeWrite(id, sha, wrong, USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(store.observeFrozenNativeClaim(id, sha, USER, owner)).contains(claim);
        assertThat(store.frozenReadMayRelease(id, sha, USER, owner)).isFalse();
        assertThat(store.requireStartedFrozenWrite(id, sha, USER, owner).write()).isEqualTo(binding);
        StageExactIntentFixture.assertNoChild(db, id,
                store.requireFrozenExactIntent(id, sha, USER, owner), owner);
        var started = store.requireStartedFrozenWrite(id, sha, USER, owner);
        assertThat(started.write().fileColumn()).isEqualTo(binding.fileColumn());
        assertThat(started.write().expectedRows()).isEqualTo(binding.expectedRows());
        assertThat(store.observeFrozenNativeClaim(id, sha, USER, owner)).contains(claim);
        assertThatThrownBy(() -> store.requireAuthorizedFrozenWrite(id, sha, USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(store.authorizeFrozenNativeDispatch(id, sha, claim, USER, owner)).isTrue();
        assertThat(store.authorizeFrozenNativeDispatch(id, sha, claim, USER, owner)).isFalse();
        verifyOriginalChildQueryAdmission(db, opened.manifest(), owner, input, provider,
                () -> store.requireAuthorizedFrozenWrite(id, sha, USER, owner));
        var inventory = input.outputInventory();
        for (var row : input.rows().rows()) {
            inventory.observe(row.uri(), row.mimeType(), row.sizeBytes(), row.checksum(), row.createdAt());
        }
        inventory.verifyComplete(binding.expectedRows());
        var noOfficialReceipt = new StageImportStore.SnapshotPublication(binding.destinationTableId(),
                binding.baseVersion() + 1, "b".repeat(64), sha, "c".repeat(64));
        assertThatThrownBy(() -> store.publishFrozenWrite(id, sha, noOfficialReceipt, USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(store.observeCommittedFrozenWrite(id, sha, USER, owner)).isEmpty();
        assertThat(store.read(id, sha, USER, owner).published()).isEmpty();
        assertThat(store.observeFrozenWriteTerminal(opened.manifest(), USER, owner)).isEmpty();
    }

    private static void verifyOriginalChildQueryAdmission(MetaExactIssuer db, StageImportManifest manifest,
            ExecutionAnchor owner, FrozenStageNativeInput.Prepared input,
            org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider provider, Runnable requireStarted) {
        var anchors = db.meta.anchors();
        String child = input.binding().childExecutionId();
        var grant = anchors.tryAcquire(child, owner.ownerId(), owner.ownerIncarnation(),
                Duration.ofMinutes(1)).orElseThrow();
        var request = new QueryAcceptanceRequest(manifest.principal(),
                StageImportRows.idempotencyKeyDigest(manifest.importId()),
                StageImportRows.requestFingerprint(manifest, input.rows()));
        org.pangrova.server.coordinator.bootstrap.MetaFrozenStageQueryFixture.acceptAndReopen(
                db.meta, db.destination, provider, manifest.tenantId(), request, grant, requireStarted);
    }

    private record ActualFrozenRead(FrozenStageReadIssuer.Issued original,
            FrozenStageReadCommand.Observation observation) {}

    /** The same physical listener and Worker incarnation are enrolled in Meta before any Stage work. */
    private static final class FrozenReadPeer implements AutoCloseable {
        final TestTlsAuthority tls;
        final TestTlsAuthority.Identity coordinator;
        final String secret = UUID.randomUUID().toString();
        final WorkerHttpServer server;
        final AtomicInteger entered = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();
        final java.util.concurrent.atomic.AtomicReference<FrozenStageReadHandler> active =
                new java.util.concurrent.atomic.AtomicReference<>();
        final FrozenStageReadResource endpoint;

        FrozenReadPeer(TaskManager manager, TestTlsAuthority tls) throws Exception {
            this.tls = tls;
            var worker = tls.issue("frozen-worker", "localhost", false);
            coordinator = tls.issue("frozen-coordinator", "localhost", false);
            var config = new WorkerHttpServer.WorkerHttpConfig(0, "localhost", 0, secret, "grpc",
                    new WorkerHttpServer.CopyTaskTls(worker.certificateChain(), worker.privateKey(), tls.root()));
            server = new WorkerHttpServer(config, manager, TestExchangeTransport.INSTANCE);
            endpoint = new FrozenStageReadResource((certificate, locator) -> {
                if (!certificate.getSubjectX500Principal().getName().equals("CN=frozen-coordinator")) {
                    throw new AccessDeniedException("Unrecognized fixture coordinator");
                }
                entered.incrementAndGet();
                return java.util.Objects.requireNonNull(active.get()).read(certificate, locator);
            }, 1);
            server.installFrozenStageRead(endpoint, closed::incrementAndGet);
            server.start();
        }

        @Override public void close() throws Exception {
            server.stop();
            assertThatThrownBy(() -> server.installFrozenStageRead(endpoint, closed::incrementAndGet))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("unstarted");
            server.stop();
            assertThat(closed.get()).isOne();
        }
    }

    private static ActualFrozenRead readThroughPrivateListener(FrozenReadPeer peer, WorkerInfo workerView,
            StageFrozenNativeOutputs store, java.util.function.Function<WorkerInfo, FrozenStageReadIssuer.Issued> persist,
            java.util.function.Function<FrozenStageReadIssuer.Issued, FrozenStageReadHandler> openReader,
            boolean stopBeforeStorage) throws Exception {
        var tls = peer.tls;
        var secret = peer.secret;
        var coordinator = peer.coordinator;
        var server = peer.server;
        var entered = peer.entered;
        var active = peer.active;
        assertThat(workerView.httpPort()).isEqualTo(server.getPort());
        assertThat(workerView.copyTaskTlsPort()).isEqualTo(server.getCopyTaskTlsPort());
        try (var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(),
                new NoOpTracingProvider(), secret)) {
            var unissued = new FrozenStageReadCommand(UUID.randomUUID(), "0".repeat(64));
            byte[] payload = CompactionStageFrames.write(unissued, FrozenStageReadCommand.MAX_BYTES);
            var plaintext = HttpClient.newBuilder().build();
            var privateClient = HttpClient.newBuilder().sslContext(PemMutualTls.context(
                    coordinator.certificateChain(), coordinator.privateKey(), tls.root())).build();
            String http = "http://localhost:" + server.getPort();
            String https = "https://localhost:" + server.getCopyTaskTlsPort();
            var plainResponse = plaintext.send(readRequest(http, secret, payload),
                    HttpResponse.BodyHandlers.discarding());
            assertThat(plainResponse.statusCode()).isEqualTo(403);
            var rejected = privateClient.send(readRequest(https, "incorrect", payload),
                    HttpResponse.BodyHandlers.discarding());
            assertThat(rejected.statusCode()).isEqualTo(401);
            assertThat(entered.get()).isZero();
            dispatcher.configureCopyTaskTls(new ShuffleTlsConfig(coordinator.certificateChain(),
                    coordinator.privateKey(), tls.root(), "localhost"));
            var issued = persist.apply(workerView);
            var event = issued.event();
            var original = issued.assignment();
            active.set(openReader.apply(issued));
            var attempt = original.seal().getAttempt();
            dispatcher.setControlEpochSupplier(attempt::getControlEpoch);
            dispatcher.setExecutionOwnerResolver(ignored ->
                    org.pangrova.protocol.rest.task.ExecutionOwnerIdentity.from(attempt.getExecutionOwner()));
            dispatcher.setRecoveryWorkers(List::of);
            assertThatThrownBy(() -> dispatcher.readFrozenStage(event, original))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("not currently registered");
            assertThat(entered.get()).isZero();
            dispatcher.setRecoveryWorkers(() -> List.of(workerView));
            var accepted = new FrozenStageReadCoordinator(store, (task, assignment) -> {
                dispatcher.readFrozenStage(task, assignment);
                throw new IllegalStateException("Fixture drops the reply after Worker completion");
            });
            if (stopBeforeStorage) {
                assertThatThrownBy(() -> accepted.executeRecorded(event, original, USER))
                        .isInstanceOf(RuntimeException.class);
                assertThat(entered.get()).isOne();
                return new ActualFrozenRead(issued, null);
            }
            var observed = accepted.executeRecorded(event, original, USER);
            assertThat(entered.get()).isOne();
            return new ActualFrozenRead(issued, observed);
        }
    }

    private static HttpRequest readRequest(String host, String secret, byte[] payload) {
        return HttpRequest.newBuilder(URI.create(host + FrozenStageReadCommand.PATH)).timeout(Duration.ofSeconds(45))
                .header("Content-Type", "application/json").header("X-Internal-Auth", secret)
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload)).build();
    }

    private static StageImportAccess.FrozenReadIssue originalIssue(FrozenStageReadAssignment assignment,
            UUID eventId, String workerId) {
        var seal = assignment.seal();
        var issuance = new StageImportAccess.OriginalIssuance(eventId,
                HexFormat.of().formatHex(seal.getCanonicalRequestChecksum().getDigest().toByteArray()),
                seal.toByteArray());
        return new StageImportAccess.FrozenReadIssue(workerId, seal.getAttempt().getTaskId(),
                assignment.maxReadBytes(), issuance);
    }



    private static void assertRetirementGuard(StageFrozenNativeOutputs store, UUID id, String digest,
            ExecutionAnchor owner, boolean shouldRetire) {
        var observation = store.observeFrozenRead(id, digest, USER, owner);
        assertThat(observation).isNotInstanceOf(StageImportStore.FrozenReadObservation.Absent.class);
        assertThat(store.frozenReadMayRelease(id, digest, USER, owner)).isEqualTo(shouldRetire);
        assertThat(store.observeFrozenRead(id, digest, USER, owner)).isEqualTo(observation);
    }

    private static Optional<Long> durableReadback(StageFrozenNativeOutputs store, UUID id, String digest,
            ExecutionAnchor owner, StageImportAccess.FrozenReadIssue issue) {
        var result = store.observeFrozenRead(id, digest, USER, owner);
        if (!(result instanceof StageImportStore.FrozenReadObservation.Joined joined)) return Optional.empty();
        assertThat(joined.workerId()).isEqualTo(issue.workerId());
        assertThat(joined.issued()).isEqualTo(issue.original().eventId());
        return Optional.of(joined.bytes());
    }

    @Test
    void privateCancellationBeforeAnyWorkerIssueAbortsOnlyAfterExistingDrainWithoutProviderIo() throws Exception {
        try (var http = new StageExactOssFixture(directory); var provider = http.provider();
                var db = new MetaExactIssuer(directory, StageExactJoinedTaskIntegrationTest.exactDestination(
                        http.location("incoming").profile().endpoint()))) {
            var incoming = http.location("incoming");
            var destination = StageExactJoinedTaskIntegrationTest.exactDestination(incoming.profile().endpoint());
            var source = original(provider.accessor(incoming.profile()), incoming, "file.bin", new byte[]{3});
            var opened = db.open(incoming.profile().name(), List.of(source));
            var anchors = db.meta.anchors();
            var generations = StageExactIntentFixture.generations(directory.resolve("cancel-keys"));
            try (var keys = generations.first()) {
                var store = db.meta.exactRole(destination, keys).publication();
                AtomicInteger drains = new AtomicInteger();
                var prep = new StageImportJobService.Preparation() {
                    @Override public void recoverPredecessors(StageImportManifest m, UserIdentity a,
                            ExecutionAnchor e) {
                        assertThat(db.role.journal().open(m, a, e)).isEmpty();
                        drains.incrementAndGet();
                    }
                    @Override public void signalCancellation(StageImportManifest m, UserIdentity a, ExecutionAnchor e) {
                        recoverPredecessors(m, a, e);
                    }
                    @Override public void cleanupPending(StageImportManifest m, UserIdentity a, ExecutionAnchor e) {
                        throw new AssertionError("No governed transfer for exact cancellation");
                    }
                    @Override public StageImportManifest.VerifiedCopy prepare(StageImportManifest m,
                            StageImportManifest.Source source, UserIdentity a, ExecutionAnchor e) {
                        throw new AssertionError("Cancellation never prepares a source");
                    }
                };
                try (var service = privateService(db.role.jobs(), store, db.ownership(), prep, keys)) {
                    int requests = http.requestCount();
                    UUID id = opened.manifest().importId();
                    service.cancelPrivateExact(id, "tenant", USER);
                    assertThat(service.pollOnce()).isOne();
                    assertThat(drains).hasValue(2);
                    assertThat(db.role.jobs().find(id, "tenant", "alice").orElseThrow().terminal())
                            .contains(StageImportTerminal.ABORTED);
                    assertThat(anchors.current(opened.manifest().executionId())).isEmpty();
                    assertThat(http.requestCount()).isEqualTo(requests);
                    assertThat(service.pollOnce()).isZero();
                }
            }
        }
    }

    private static StageImportManifest.Source original(org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor,
            ObjectLocation root, String path, byte[] bytes) throws Exception {
        var revision = accessor.putReservedRevision(root, path, new ByteArrayInputStream(bytes), bytes.length, null);
        return new StageImportManifest.Source(path, revision.versionId(), accessor.statRevision(root, revision).etag(),
                bytes.length);
    }

    private static BlobObjectId object(byte[] bytes) {
        return new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes), bytes.length);
    }

    static StageImportJobService privateService(StageImportJobStore jobs,
            org.pangrova.persistence.file.api.importing.ExactStagePreparation store,
            StageImportJobService.Ownership ownership, StageImportJobService.Preparation preparation,
            ManagedFileCapabilityKeyring keys) {
        // The fixture uses actual source SDK and durable target fixture, not public source eligibility or Native catalogue.
        var authority = new StageImportJobService.Authority() {
            @Override public StageImportJobStore.Submission resolve(String tenant, UserIdentity actor,
                    org.pangrova.common.client.stage.StageImportRequest request) {
                throw new AssertionError("Fixture already has original sealed intent");
            }
            @Override public UserIdentity current(StageImportJobStore.Submission submission) {
                assertThat(submission.publicationMode()).isEqualTo(StagePublicationMode.EXACT_VERSIONED);
                return USER;
            }
            @Override public long currentBaseVersion(StageImportJobStore.Submission submission) {
                return submission.destination().baseVersion();
            }
        };
        return new StageImportJobService(new StageImportJobService.Dependencies(jobs, store, ownership, authority,
                (submission, path, actor) -> { throw new AssertionError("Fixture sources are already discovered"); },
                preparation, null), 1, StagePublicationMode.EXACT_VERSIONED, keys);
    }

}
