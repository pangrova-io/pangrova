package org.pangrova.testing.integration.control.file;

import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.PGConnection;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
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
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider()) {
            var incoming = http.location("incoming");
            var destination = StageExactJoinedTaskIntegrationTest.exactDestination(incoming.profile().endpoint());
            var accessor = uploader.accessor(incoming.profile());
            byte[] first = {7, 19, 31};
            byte[] second = {11, 23, 37};
            var originals = List.of(original(accessor, incoming, "a.bin", first),
                    original(accessor, incoming, "b.bin", second));
            var contents = Map.of(originals.get(0).sha256(), object(first), originals.get(1).sha256(), object(second));
            var opened = StageOriginalLateReceiptIntegrationTest.openManifest(db, destination,
                    incoming.profile().name(), originals);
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
                    assertThat(service.pollOnce()).isOne();
                    assertThat(store.observeJoinedExactFiles(id, opened.manifest().sha256(), USER, opened.owner()))
                            .hasSize(1);
                    assertThat(service.pollOnce()).isOne();
                    assertThat(store.observeJoinedExactFiles(id, opened.manifest().sha256(), USER, opened.owner()))
                            .hasSize(2);
                    int completedRequests = http.requestCount();
                    assertThat(service.pollOnce()).isOne();
                    assertThat(anchors.current(opened.manifest().executionId())).isEmpty();
                    assertThat(opened.jobs().runnable(StagePublicationMode.EXACT_VERSIONED, 8)).isEmpty();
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
            int calls = http.requestCount();
            try (var keys = generations.second()) {
                var store = StageOriginalLateReceiptIntegrationTest.exactOrchestrationStore(db, destination, keys);
                var recovered = ownership.acquire(opened.manifest().executionId()).orElseThrow();
                assertThat(store.observeFrozenExactIntent(opened.manifest(), USER, recovered)).contains(frozen);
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
                    service.cancelPrivateExact(id, "tenant", USER);
                    assertThat(opened.jobs().find(id, "tenant", "alice").orElseThrow().cancelRequested()).isTrue();
                    assertThat(opened.jobs().find(id, "tenant", "alice").orElseThrow().terminal()).isEmpty();
                    assertThat(service.pollOnce()).isZero();
                    StageExactIntentFixture.assertNoChild(db, id, frozen);
                    assertThat(http.requestCount()).isEqualTo(calls);
                }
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
