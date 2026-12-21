package org.pangrova.testing.integration.control.file;

import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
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
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionRetirement;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadCommand;
import org.pangrova.protocol.stage.FrozenStageReadQualification;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.worker.copy.FrozenStageReadHandler;
import org.pangrova.worker.copy.StageFrozenFileReadback;
import org.pangrova.worker.copy.WorkerFrozenStageReadOwner;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.http.endpoint.FrozenStageReadResource;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.postgresql.PGConnection;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.sql.SQLException;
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
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual private orchestration, original joined SDK Worker evidence and existing durable intent. */
class StagePrivateOrchestrationIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    @TempDir Path directory;

    @Test
    void privateExactPollerJoinsEachActualSourceThenRetainsOneFrozenIntentWithoutChild() throws Exception {
        verifyPrivateExactReadback(MigratedPostgres.create(), directory);
    }

    @Test
    void writeClaimRetainsOriginalReadAndNeverCreatesASecondChild() throws Exception {
        verifyPrivateExactReadback(MigratedPostgres.create(), directory, true);
    }

    static void verifyPrivateExactReadback(DataSource db, Path directory) throws Exception {
        verifyPrivateExactReadback(db, directory, false);
    }

    @Test
    void claimedChildCancelledBeforeAdmissionRecoversItsOriginalStageAbort() throws Exception {
        verifyPrivateExactReadback(MigratedPostgres.create(), directory, false, true);
    }

    static void verifyPrivateExactReadback(DataSource db, Path directory, boolean claimChild) throws Exception {
        verifyPrivateExactReadback(db, directory, claimChild, false);
    }

    static void verifyPrivateExactReadback(DataSource db, Path directory, boolean claimChild,
            boolean cancelClaimBeforeAdmission) throws Exception {
        verifyPrivateExactReadback(db, directory, claimChild, cancelClaimBeforeAdmission, false);
    }

    @Test
    void originalReaderCanStopBeforeOpeningStorageWithoutAReadResult() throws Exception {
        verifyPrivateExactReadback(MigratedPostgres.create(), directory, false, false, true);
    }

    static void verifyPrivateExactReadback(DataSource db, Path directory, boolean claimChild,
            boolean cancelClaimBeforeAdmission, boolean stopBeforeStorage) throws Exception {
        verifyPrivateExactReadback(db, directory, claimChild, cancelClaimBeforeAdmission, stopBeforeStorage, false);
    }

    @Test
    void failedReadWithAnOpenedRangeJoinsItsOriginalStorageBeforeCancel() throws Exception {
        verifyPrivateExactReadback(MigratedPostgres.create(), directory, false, false, false, true);
    }

    static void verifyPrivateExactReadback(DataSource db, Path directory, boolean claimChild,
            boolean cancelClaimBeforeAdmission, boolean stopBeforeStorage, boolean stopAfterRangeOpen) throws Exception {
        verifyPrivateExactReadback(db, directory, claimChild, cancelClaimBeforeAdmission,
                stopBeforeStorage, stopAfterRangeOpen, false);
    }

    @Test
    void missingOriginalStorageExitReceiptBlocksRetirementAfterOwnerChange() throws Exception {
        verifyPrivateExactReadback(MigratedPostgres.create(), directory, false, false, false, true, true);
    }

    static void verifyPrivateExactReadback(DataSource db, Path directory, boolean claimChild,
            boolean cancelClaimBeforeAdmission, boolean stopBeforeStorage, boolean stopAfterRangeOpen,
            boolean loseStorageExitReceipt) throws Exception {
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider()) {
            var incoming = http.location("incoming");
            var destination = StageExactJoinedTaskIntegrationTest.exactDestination(incoming.profile().endpoint());
            var accessor = uploader.accessor(incoming.profile());
            byte[] first = {7, 19, 31};
            byte[] second = {11, 23, 37};
            var originals = List.of(original(accessor, incoming, "a.bin", first),
                    original(accessor, incoming, "b.bin", second));
            var contents = Map.of(originals.get(0).sha256(), object(first), originals.get(1).sha256(), object(second));
            var opened = StageOriginalLateReceiptIntegrationTest.discoverManifestAtBase(db, destination,
                    incoming.profile().name(), originals, 0);
            var generations = StageExactIntentFixture.generations(directory.resolve("poller-keys"));
            var anchors = new JdbcExecutionAnchorStore(db);
            var ownership = actualOwnership(anchors);
            UUID id = opened.manifest().importId();
            StageImportStore.FrozenExactIntent frozen;
            try (var keys = generations.first()) {
                var store = StageOriginalLateReceiptIntegrationTest.exactOrchestrationStore(db, destination, keys);
                var prep = new StageImportJobService.Preparation() {
                    @Override public void recoverPredecessors(StageImportManifest m, UserIdentity actor,
                            ExecutionAnchor anchor) {
                        assertThat(store.openAttempts(m.importId(), m.sha256(), actor, anchor)).isEmpty();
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
                        var issued = StageOriginalLateReceiptIntegrationTest.issueExistingSource(db, store,
                                opened.jobs(), m, anchor, source, contents.get(source.sha256()), 120_000, false);
                        try {
                            StageExactJoinedTaskIntegrationTest.runActualJoinedSource(directory, db, http, incoming, issued,
                                    contents.get(source.sha256()), null);
                        } catch (Exception failure) {
                            throw new IllegalStateException(failure);
                        }
                        return store.requireJoinedExactFile(issued.attempt().request(), actor, anchor);
                    }
                };
                try (var service = privateService(opened.jobs(), store, ownership, prep, keys)) {
                    assertThat(service.publicImportEnabled()).isFalse();
                    assertThatThrownBy(() -> service.describe(id, "tenant", USER))
                            .isInstanceOf(AccessDeniedException.class);
                    var owner = opened.owner();
                    var manifest = opened.manifest();
                    var altered = opened.jobs().owned(id, owner).submission()
                            .manifest(manifest.discoveredAt().plusSeconds(1), originals);
                    assertThatThrownBy(() -> store.observeFrozenWriteTerminal(altered, USER, owner))
                            .isInstanceOf(AccessDeniedException.class);
                    service.recoverClaim(owner);
                    assertThat(store.observeFrozenWriteTerminal(manifest, USER, owner)).isEmpty();
                    assertThatThrownBy(() -> store.observeJoinedExactFiles(id, manifest.sha256(), USER, owner))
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
                        var rows = opened.jobs().sources(id, "tenant", USER.principal(), page, 1).orElseThrow();
                        assertThat(rows.sources()).singleElement().satisfies(entry -> {
                            assertThat(entry.relativePath()).isEqualTo(original.relativePath());
                            assertThat(entry.sourceSha256()).isEqualTo(original.sha256());
                            assertThat(entry.contentSha256()).isEqualTo(contents.get(original.sha256()).checksum());
                            assertThat(entry.phase().name()).isEqualTo("JOINED");
                        });
                    }
                    assertThat(opened.jobs().sources(id, "tenant", "other", 0, 1)).isEmpty();
                    assertThat(http.requestCount()).isEqualTo(completedRequests);
                    assertThat(service.pollOnce()).isOne();
                    assertThat(anchors.current(opened.manifest().executionId())).isEmpty();
                    assertThat(opened.jobs().runnable(StagePublicationMode.EXACT_VERSIONED, 8)).isEmpty();
                    assertThat(opened.jobs().runnable(StagePublicationMode.EXACT_VERSIONED, 8, true))
                            .containsExactly(id);
                    assertThat(service.pollOnce()).isZero();
                    assertThat(http.requestCount()).isEqualTo(completedRequests);
                    var reader = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    frozen = store.requireFrozenExactIntent(id, opened.manifest().sha256(), USER, reader);
                    assertThat(opened.jobs().owned(id, reader).terminal()).isEmpty();
                    assertThat(opened.jobs().allowChildSubmission(id, reader)).isFalse();
                    assertPrivateChildAdmissionRejected(db, anchors, id, frozen);
                    assertThat(ownership.release(reader)).isTrue();
                }
            }
            try (var keys = generations.second(); var readWorker = TaskManager.forHttpWiringOnly()) {
                var store = StageOriginalLateReceiptIntegrationTest.exactOrchestrationStore(db, destination, keys);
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
                var acquired = readThroughPrivateListener(directory, readWorker, store, worker -> {
                    var inventory = worker.capabilityInventory();
                    var role = new FrozenStageReadQualification(destination.revisionScopeSha256(), "3".repeat(64),
                            Sha256Digests.sha256Hex(inventory.toByteArray()));
                    var installed = new FrozenStageReadIssuer.AcceptedWorker(worker.workerId(), local);
                    try (var journal = new JdbcQueryStateJournal(db,
                            new StateJournalConfig("JDBC", null, 100, 50, 24, 1000))) {
                        var issuer = new FrozenStageReadIssuer(store,
                                event -> journal.appendTaskIssuancesSync(List.of(event)), clock);
                        assertThatThrownBy(() -> issuer.issue(opened.manifest(), USER, recovered, role, installed,
                                List.of(), 1, combinedBytes)).isInstanceOf(IllegalStateException.class);
                        assertThatThrownBy(() -> issuer.issue(opened.manifest(), USER, recovered, role, installed,
                                List.of(worker), 1, combinedBytes - 1)).isInstanceOf(IllegalStateException.class);
                        var issued = issuer.issue(opened.manifest(), USER, recovered, role, installed,
                                List.of(worker), 1, combinedBytes);
                        var replay = issuer.issue(opened.manifest(), USER, recovered, role, installed,
                                List.of(worker), 1, combinedBytes);
                        assertThat(replay.event().context()).isEqualTo(issued.event().context());
                        assertThat(replay.assignment()).isEqualTo(issued.assignment());
                        assertThat(store.observeFrozenRead(id, digest, USER, recovered))
                                .isEqualTo(new StageImportStore.FrozenReadObservation.Pending(
                                        issued.event().context().eventId(), worker.workerId()));
                        assertThat(store.frozenReadMayRelease(id, digest, USER, recovered)).isFalse();
                        assertRetirementGuard(db, recovered, false, 1);
                        assertThatThrownBy(() -> issuer.issue(opened.manifest(), USER, recovered, role, installed,
                                List.of(worker), 1, combinedBytes + 1)).isInstanceOf(RuntimeException.class);
                        return issued;
                    }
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
                        opened.jobs().cancel(id, "tenant", USER);
                        assertThatThrownBy(() -> store.abort(id, digest, USER, successor))
                                .isInstanceOf(IllegalStateException.class)
                                .hasMessageContaining("Original frozen FILE read drain is not proved");
                        assertRetirementGuard(db, successor, false, 2);
                        StageExactIntentFixture.assertNoChild(db, id, frozen);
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
                    StageExactIntentFixture.assertNoChild(db, id, frozen);
                    int expectedRequests = requestsBeforeWorker + (stopBeforeStorage ? 0 : 2);
                    assertThat(http.requestCount()).isEqualTo(expectedRequests);
                    // The transport has already unwound with an error. Only the persisted stop
                    // can release this original owner; a replacement must not claim the FILE again.
                    assertThat(ownership.release(recovered)).isTrue();
                    var successor = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    assertThat(successor.fencingToken()).isGreaterThan(recovered.fencingToken());
                    assertThat(store.observeFrozenRead(id, digest, USER, successor)).isEqualTo(stopped);
                    assertThat(store.frozenReadMayRelease(id, digest, USER, successor)).isTrue();
                    opened.jobs().cancel(id, "tenant", USER);
                    assertThat(store.abort(id, digest, USER, successor).aborted()).isTrue();
                    StageExactIntentFixture.assertNoChild(db, id, frozen);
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
                assertThat(durableReadback(db, recovered, issue)).contains(combinedBytes);
                assertThat(store.observeFrozenRead(id, digest, USER, recovered))
                        .isEqualTo(new StageImportStore.FrozenReadObservation.Joined(command.issuanceEventId(),
                                "worker", combinedBytes, selected.rowManifestSha256()));
                assertThat(store.frozenReadMayRelease(id, digest, USER, recovered)).isTrue();
                assertRetirementGuard(db, recovered, true, 3);
                store.recordFrozenReadback(id, digest, issue, readback.verifiedBytes(), USER, recovered);
                assertThat(durableReadback(db, recovered, issue)).contains(combinedBytes);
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
                try (var service = privateService(opened.jobs(), store, ownership, prep, keys)) {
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
                        store.claimFrozenNativeWrite(id, digest, nativeClaim(nativeInput), USER, successor);
                        StageExactIntentFixture.assertNoChild(db, id, frozen);
                    }
                    if (claimChild) {
                        verifyOriginalClaim(db, store, opened, successor, nativeInput);
                        assertThat(ownership.release(successor)).isTrue();
                        return;
                    }
                    assertThat(ownership.release(successor)).isTrue();
                    service.cancelPrivateExact(id, "tenant", USER);
                    assertThat(opened.jobs().find(id, "tenant", "alice").orElseThrow().cancelRequested()).isTrue();
                    assertThat(opened.jobs().find(id, "tenant", "alice").orElseThrow().terminal()).isEmpty();
                    assertThat(service.pollOnce()).isZero();
                    var cancelledOwner = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    assertThatThrownBy(() -> store.requireFrozenExactFile(id, digest, source, USER, cancelledOwner))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThatThrownBy(() -> store.requireCurrentFrozenWrite(id, digest, USER, cancelledOwner))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThat(store.observeFrozenWriteTerminal(opened.manifest(), USER, cancelledOwner)).isEmpty();
                    assertThat(store.abort(id, digest, USER, cancelledOwner).aborted()).isTrue();
                    assertThat(opened.jobs().owned(id, cancelledOwner).terminal()).isEmpty();
                    assertThat(ownership.release(cancelledOwner)).isTrue();
                    // A successor must recover the durable abort without reopening a FILE locator or the child.
                    var terminalOwner = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                    assertThat(store.observeFrozenWriteTerminal(opened.manifest(), USER, terminalOwner))
                            .contains(StageImportTerminal.ABORTED);
                    service.recoverClaim(terminalOwner);
                    assertThat(opened.jobs().find(id, "tenant", "alice").orElseThrow().terminal())
                            .contains(StageImportTerminal.ABORTED);
                    assertThat(anchors.current(opened.manifest().executionId())).isEmpty();
                    StageExactIntentFixture.assertNoChild(db, id, frozen);
                    assertThat(http.requestCount()).isEqualTo(checkedRequests);
                }
            }
        }
    }

    private static StageImportStore.FrozenNativeClaim nativeClaim(FrozenStageNativeInput.Prepared input) {
        var binding = input.binding();
        return new StageImportStore.FrozenNativeClaim(binding.childExecutionId(), input.read().issued(),
                binding.rowManifestSha256(), input.outputInventory().expectedProjectionSha256(),
                "e".repeat(64), "selected-write-Worker", UUID.randomUUID(),
                UUID.randomUUID(), "f".repeat(64));
    }

    private static void verifyOriginalClaim(DataSource db, StageImportStore store,
            StageOriginalLateReceiptIntegrationTest.OpenedManifest opened, ExecutionAnchor owner,
            FrozenStageNativeInput.Prepared input) throws Exception {
        var id = opened.manifest().importId();
        var sha = opened.manifest().sha256();
        var binding = input.binding();
        var claim = nativeClaim(input);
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
                store.requireFrozenExactIntent(id, sha, USER, owner));
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM query_evidence_retention WHERE execution_id=? AND owner_id=?
                """)) {
            query.setString(1, binding.childExecutionId());
            query.setString(2, id.toString());
            try (var result = query.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getLong(1)).isOne();
            }
        }
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT projection_sha256,worker_id,worker_domain,worker_incarnation,file_column,expected_rows,
                       worker_inventory_sha256,eligible
                FROM stage_frozen_native_preparation_v WHERE child_execution_id=?
                """)) {
            query.setString(1, binding.childExecutionId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("projection_sha256")).isEqualTo(claim.physicalProjectionSha256());
                assertThat(row.getString("worker_id")).isEqualTo(claim.workerId());
                assertThat(row.getString("worker_domain")).isEqualTo(claim.workerAdmissionDomainId().toString());
                assertThat(row.getString("worker_incarnation")).isEqualTo(claim.workerIncarnationId().toString());
                assertThat(row.getString("worker_inventory_sha256")).isEqualTo(claim.workerInventorySha256());
                assertThat(row.getString("file_column")).isEqualTo(binding.fileColumn());
                assertThat(row.getInt("expected_rows")).isEqualTo(binding.expectedRows());
                assertThat(row.getBoolean("eligible")).isTrue();
                assertThat(row.next()).isFalse();
            }
        }
        verifyOriginalChildQueryAdmission(db, opened.manifest(), owner, input);
        var inventory = input.outputInventory();
        for (var row : input.rows().rows()) {
            inventory.observe(row.uri(), row.mimeType(), row.sizeBytes(), row.checksum(), row.createdAt());
        }
        inventory.verifyComplete(binding.expectedRows());
        var noOfficialReceipt = new StageImportStore.SnapshotPublication(binding.destinationTableId(),
                binding.baseVersion() + 1, "b".repeat(64), sha, "c".repeat(64));
        assertThatThrownBy(() -> store.publishFrozenWrite(id, sha, noOfficialReceipt, USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> FrozenStagePublicationAssertions.observe(db, opened.manifest(), binding, List.of()))
                .isInstanceOf(AssertionError.class).hasMessageContaining("expected one terminal write");
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT 1 FROM stage_published_exact_file_references WHERE import_id=?
                """)) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void verifyOriginalChildQueryAdmission(DataSource db, StageImportManifest manifest,
            ExecutionAnchor owner, FrozenStageNativeInput.Prepared input) throws SQLException {
        var anchors = new JdbcExecutionAnchorStore(db);
        String child = input.binding().childExecutionId();
        var grant = anchors.tryAcquire(child, owner.ownerId(), owner.ownerIncarnation(),
                Duration.ofMinutes(1)).orElseThrow();
        var request = new QueryAcceptanceRequest(manifest.principal(),
                StageImportRows.idempotencyKeyDigest(manifest.importId()),
                StageImportRows.requestFingerprint(manifest, input.rows()));
        var receipt = QueryAcceptance.pending(request, child, QueryAcceptance.DEFAULT_RETENTION_MS);
        var event = new QueryStateEvent(JournalEventContext.create(System.currentTimeMillis(), owner.ownerId()),
                child, input.rows().sql(), "{}", "QUEUED", null, receipt);
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 50, 24, 1000))) {
            assertThat(journal.acceptFencedQuerySync(event, grant).newExecution()).isTrue();
            var retry = new QueryStateEvent(JournalEventContext.create(System.currentTimeMillis(), owner.ownerId()),
                    child, input.rows().sql(), "{}", "QUEUED", null, receipt);
            assertThat(journal.acceptFencedQuerySync(retry, grant).acceptance()).isEqualTo(receipt);
            assertThat(journal.findAcceptance(manifest.principal(), request.idempotencyKeyDigest())).contains(receipt);
        }
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT count(*) FROM query_state_journal WHERE query_id=? AND state='QUEUED'")) {
            query.setString(1, child);
            try (var result = query.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getLong(1)).isOne();
            }
        }
    }

    private record ActualFrozenRead(FrozenStageReadIssuer.Issued original,
            FrozenStageReadCommand.Observation observation) {}

    private static ActualFrozenRead readThroughPrivateListener(Path directory, TaskManager manager,
            StageImportStore store, java.util.function.Function<WorkerInfo, FrozenStageReadIssuer.Issued> persist,
            java.util.function.Function<FrozenStageReadIssuer.Issued, FrozenStageReadHandler> openReader,
            boolean stopBeforeStorage) throws Exception {
        try (var tls = new TestTlsAuthority(directory)) {
            var worker = tls.issue("frozen-worker", "localhost", false);
            var coordinator = tls.issue("frozen-coordinator", "localhost", false);
            String secret = UUID.randomUUID().toString();
            var config = new WorkerHttpServer.WorkerHttpConfig(0, "localhost", 0, secret, "grpc",
                    new WorkerHttpServer.CopyTaskTls(worker.certificateChain(), worker.privateKey(), tls.root()));
            var server = new WorkerHttpServer(config, manager, TestExchangeTransport.INSTANCE);
            var entered = new AtomicInteger();
            var closed = new AtomicInteger();
            var active = new java.util.concurrent.atomic.AtomicReference<FrozenStageReadHandler>();
            var endpoint = new FrozenStageReadResource((certificate, locator) -> {
                if (!certificate.getSubjectX500Principal().getName().equals("CN=frozen-coordinator")) {
                    throw new AccessDeniedException("Unrecognized fixture coordinator");
                }
                entered.incrementAndGet();
                return java.util.Objects.requireNonNull(active.get()).read(certificate, locator);
            }, 1);
            server.installFrozenStageRead(endpoint, closed::incrementAndGet);
            try (var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(),
                    new NoOpTracingProvider(), secret)) {
                server.start();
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
                var workerView = new WorkerInfo("worker", "localhost", server.getPort(), 0, 0,
                        HealthState.ACTIVE, MemoryPressure.NONE, 0, 0, 1024, Instant.now(), 0, null, 2, null,
                        List.of(), null, StageWorkerRegistrationIntegrationTest.actualNativeCatalogue(),
                        server.getCopyTaskTlsPort(), manager.workerExecutionIdentity());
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
            } finally {
                server.stop();
                assertThatThrownBy(() -> server.installFrozenStageRead(endpoint, closed::incrementAndGet))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("unstarted");
                server.stop();
                assertThat(closed.get()).isOne();
            }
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

    private static void assertRetirementGuard(DataSource db, ExecutionAnchor owner, boolean shouldRetire, int expectedEvents) {
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            try {
                assertThat(JdbcExecutionRetirement.retireQuery(connection, owner)).isEqualTo(shouldRetire);
                try (var retained = connection.prepareStatement("""
                        SELECT COUNT(*) FROM task_state_journal
                        WHERE query_id=? AND task_id LIKE 'stage-frozen-read-%'
                        """)) {
                    retained.setString(1, owner.executionId());
                    try (var rows = retained.executeQuery()) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getInt(1)).isEqualTo(expectedEvents);
                    }
                }
            } finally {
                connection.rollback();
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Fixture could not observe the atomic retirement decision", failure);
        }
    }

    private static Optional<Long> durableReadback(DataSource db, ExecutionAnchor owner,
            StageImportAccess.FrozenReadIssue issue) throws SQLException {
        try (var connection = db.getConnection();
             var statement = connection.prepareStatement("""
                    SELECT frozen_stage_read_bytes FROM task_state_journal
                    WHERE query_id=? AND task_id=? AND worker_id=? AND owner_incarnation=?
                        AND owner_fencing_token=? AND state='FINISHED'
                    """)) {
            statement.setString(1, owner.executionId());
            statement.setString(2, issue.taskId());
            statement.setString(3, issue.workerId());
            statement.setString(4, owner.ownerIncarnation());
            statement.setLong(5, owner.fencingToken());
            try (var matches = statement.executeQuery()) {
                if (!matches.next()) return Optional.empty();
                long bytes = matches.getLong(1);
                assertThat(matches.wasNull()).isFalse();
                assertThat(matches.next()).isFalse();
                return Optional.of(bytes);
            }
        }
    }

    @Test
    void privateCancellationBeforeAnyWorkerIssueAbortsOnlyAfterExistingDrainWithoutProviderIo() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = StageExactJoinedTaskIntegrationTest.exactDestination(incoming.profile().endpoint());
            var source = original(provider.accessor(incoming.profile()), incoming, "file.bin", new byte[]{3});
            var opened = StageOriginalLateReceiptIntegrationTest.openManifest(db, destination,
                    incoming.profile().name(), List.of(source));
            var anchors = new JdbcExecutionAnchorStore(db);
            var generations = StageExactIntentFixture.generations(directory.resolve("cancel-keys"));
            try (var keys = generations.first()) {
                var store = StageOriginalLateReceiptIntegrationTest.exactOrchestrationStore(db, destination, keys);
                AtomicInteger drains = new AtomicInteger();
                var prep = new StageImportJobService.Preparation() {
                    @Override public void recoverPredecessors(StageImportManifest m, UserIdentity a,
                            ExecutionAnchor e) {
                        assertThat(store.openAttempts(m.importId(), m.sha256(), a, e)).isEmpty();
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
                try (var service = privateService(opened.jobs(), store, actualOwnership(anchors), prep, keys)) {
                    int requests = http.requestCount();
                    UUID id = opened.manifest().importId();
                    service.cancelPrivateExact(id, "tenant", USER);
                    assertThat(service.pollOnce()).isOne();
                    assertThat(drains).hasValue(2);
                    assertThat(opened.jobs().find(id, "tenant", "alice").orElseThrow().terminal())
                            .contains(StageImportTerminal.ABORTED);
                    assertThat(anchors.current(opened.manifest().executionId())).isEmpty();
                    assertThat(http.requestCount()).isEqualTo(requests);
                    assertThat(service.pollOnce()).isZero();
                }
            }
        }
    }

    private static void assertPrivateChildAdmissionRejected(DataSource db, JdbcExecutionAnchorStore anchors,
            UUID id, StageImportStore.FrozenExactIntent frozen) throws Exception {
        String child = frozen.write().childExecutionId();
        assertThatThrownBy(() -> anchors.tryAcquire(child, "owner", "incarnation", Duration.ofMinutes(2)))
                .isInstanceOf(IllegalStateException.class)
                .hasRootCauseInstanceOf(SQLException.class)
                .rootCause().hasMessageContaining("Private exact Stage intent has no qualified child admission");
        try (var connection = db.getConnection(); var statement = connection.createStatement()) {
            String metadata = connection.unwrap(PGConnection.class).escapeIdentifier(connection.getSchema());
            statement.execute("CREATE SCHEMA IF NOT EXISTS shuffle");
            connection.setSchema("shuffle");
            assertThat(connection.getSchema()).isEqualTo("shuffle");
            try (var insert = connection.prepareStatement("""
                    INSERT INTO %s.execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,
                            acquired_at,expires_at) VALUES(?,'owner','incarnation',1,now(),now()+INTERVAL '1 hour')
                    """.formatted(metadata))) {
                insert.setString(1, child);
                assertThatThrownBy(insert::executeUpdate).isInstanceOf(SQLException.class)
                        .hasMessageContaining("Private exact Stage intent has no qualified child admission");
            }
        }
        StageExactIntentFixture.assertNoChild(db, id, frozen);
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

    static StageImportJobService.Ownership actualOwnership(JdbcExecutionAnchorStore anchors) {
        return new StageImportJobService.Ownership() {
            @Override public Optional<ExecutionAnchor> acquire(String id) {
                return anchors.current(id).or(() -> anchors.tryAcquire(id, "owner", "incarnation",
                        Duration.ofMinutes(2)));
            }
            @Override public boolean release(ExecutionAnchor anchor) { return anchors.yield(anchor); }
        };
    }

    static StageImportJobService privateService(StageImportJobStore jobs, StageImportStore store,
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
