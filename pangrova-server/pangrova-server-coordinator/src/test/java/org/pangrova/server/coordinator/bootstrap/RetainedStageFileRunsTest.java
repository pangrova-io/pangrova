package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.file.importing.RetainedStageFileIssuer;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.RetainedStageFileAdmission;
import org.pangrova.protocol.stage.RetainedStageFileExchange;
import org.pangrova.protocol.stage.RetainedStageFileWindow;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedStageFileRunsTest {
    private static final class ReadJournal implements RetainedStageFileRuns.Journal {
        private final Map<RetainedStageFileWindow, IssuedCompactionStages.Peer> claims =
                new java.util.concurrent.ConcurrentHashMap<>();

        @Override
        public void claim(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
            if (claims.putIfAbsent(window, peer) != null) throw new IllegalStateException("Claim exists");
        }

        @Override
        public void stopBeforeGrant(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
            throw new AssertionError("No pre-grant stop was expected");
        }

        @Override
        public void close(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
            if (!claims.remove(window, peer)) throw new IllegalStateException("Unknown claim");
        }
    }

    @Test
    void qualifiedListenerIncludesBothIndependentFileRolesWithoutDuplicateRoutes() {
        var frozen = new FrozenStageReadRuns(1);
        var retained = new RetainedStageFileRuns(1, new ReadJournal());
        var services = new CoordinatorStageServices(Map.of(
                FrozenStageReadRuns.class, () -> frozen, RetainedStageFileRuns.class, () -> retained));
        var paths = services.withFrozenStageRead(List.of()).stream().map(endpoint -> endpoint.path()).toList();
        assertThat(paths).hasSize(10).doesNotHaveDuplicates()
                .containsAll(services.frozenStageReadEndpoints().stream().map(endpoint -> endpoint.path()).toList())
                .contains(RetainedStageFileExchange.CLAIM, RetainedStageFileExchange.CHECK,
                        RetainedStageFileExchange.CLOSE);
    }

    @Test
    void capacityPrecedesPinAndJournalAndIsReturnedOnIssuanceFailure() {
        var reader = new RetainedStageFileRuns(1, new ReadJournal());
        var pointer = new ExactManagedFileReference(UUID.randomUUID(), UUID.randomUUID(),
                new BlobObjectId("b".repeat(64), "c".repeat(64), 4), "application/octet-stream", "d".repeat(64));
        var denied = new IllegalStateException("Current SELECT is no longer available");
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThatThrownBy(() -> reader.dispatch(() -> {
                assertThatThrownBy(() -> reader.dispatch(() -> {
                    throw new AssertionError("Over-capacity read must never pin or journal a task");
                }, pointer, unused -> {}, unused -> {
                    throw new AssertionError("Over-capacity read must never reach the Worker");
                })).isInstanceOf(IllegalStateException.class).hasMessageContaining("capacity");
                throw denied;
            }, pointer, unused -> {}, unused -> {
                throw new AssertionError("Denied read must never reach the Worker");
            })).isSameAs(denied);
        }
    }

    @Test
    void reverseLookupIsPrivateAndOnlyOneOriginalClaimCanReturnData(@TempDir Path directory) throws Exception {
        var worker = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var peer = new IssuedCompactionStages.Peer("original", worker);
        var other = new IssuedCompactionStages.Peer("other", worker);
        var revision = new ExactObjectRevision(StorageType.OSS, "a".repeat(64), "managed/object", "original", 4);
        var pointer = new ExactManagedFileReference(UUID.randomUUID(), UUID.randomUUID(),
                new BlobObjectId("b".repeat(64), "c".repeat(64), 4), "application/octet-stream", "d".repeat(64));
        var identity = new RetainedStageFileAdmission.Identity(new SourceCatalogDeployment("catalog", "inc", 1),
                new SourceTableKey("tenant", new SchemaTableName("db", "table")),
                new SourceRetentionIdentity(4, "a".repeat(64), "b".repeat(64), "c".repeat(64)), "media",
                pointer.publicationId(), Sha256Digests.sha256Hex(pointer.uri()), pointer.object().checksum(),
                revision, 1, 2);
        var attempt = TaskAttemptId.newBuilder().setTaskId("file-read").setQueryOrJobId("query")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1).setWorkerExecutionIdentity(worker.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coord")
                        .setOwnerIncarnation("process").setFencingToken(7));
        var draft = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(100).build();
        var seal = draft.toBuilder().setCanonicalRequestChecksum(RetainedStageFileAdmission.checksum(draft, identity))
                .build();
        var assignment = new RetainedStageFileAdmission(seal, identity);
        UUID id = UUID.randomUUID();
        var event = new TaskStateEvent(new JournalEventContext(id, 1, "coord"), "query", "file-read", "original",
                "SCHEDULED", 0, 0, new TaskIssuance("localhost", 8080, "process", 7, seal.toByteArray()));
        var issued = new RetainedStageFileIssuer.Issued(event, assignment);
        var window = assignment.window(id);
        var journal = new ReadJournal();
        var reader = new RetainedStageFileRuns(1, journal);
        assertThat(new CoordinatorStageServices(Map.of()).withFrozenStageRead(List.of())).isEmpty();
        var endpoints = new CoordinatorStageServices(Map.of(RetainedStageFileRuns.class, () -> reader))
                .withFrozenStageRead(List.of());
        assertThat(endpoints).hasSize(3);
        var claim = endpoint(endpoints, RetainedStageFileExchange.CLAIM);
        var check = endpoint(endpoints, RetainedStageFileExchange.CHECK);
        var close = endpoint(endpoints, RetainedStageFileExchange.CLOSE);
        var allowed = new AtomicBoolean(true);
        Consumer<RetainedStageFileIssuer.Issued> authorize = ignored -> {
            if (!allowed.get()) throw new IllegalStateException("Current SELECT is no longer available");
        };
        var bytes = new RetainedStageFileWindow.Joined(window, new byte[] {3, 5});
        assertThatThrownBy(() -> claim.calls().execute(peer, window)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> reader.dispatch(() -> issued, pointer, authorize, admitted -> bytes))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("claim close");
        assertThatThrownBy(() -> reader.dispatch(() -> issued, pointer, authorize, admitted -> {
            try {
                claim.calls().execute(peer, window);
                allowed.set(false);
                assertThatThrownBy(() -> check.calls().execute(peer, window))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("SELECT");
                close.calls().execute(peer, window).read(RetainedStageFileExchange.Acknowledged.class).require(window);
                return bytes;
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining("SELECT");
        allowed.set(true);
        var result = reader.dispatch(() -> issued, pointer, authorize, admitted -> {
            try {
                assertThatThrownBy(() -> claim.calls().execute(other, window))
                        .isInstanceOf(IllegalArgumentException.class);
                var opened = claim.calls().execute(peer, window).read(RetainedStageFileExchange.Opened.class);
                assertThat(opened.require(window)).isEqualTo(assignment);
                assertThatThrownBy(() -> claim.calls().execute(peer, window))
                        .isInstanceOf(IllegalStateException.class);
                check.calls().execute(peer, window).read(RetainedStageFileExchange.Acknowledged.class).require(window);
                close.calls().execute(peer, window).read(RetainedStageFileExchange.Acknowledged.class).require(window);
                assertThatThrownBy(() -> check.calls().execute(peer, window))
                        .isInstanceOf(IllegalStateException.class);
                return bytes;
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        });
        assertThat(result.content()).containsExactly(3, 5);
        // The peers must still match after the originating process lost the transport response.
        assertThatThrownBy(() -> reader.dispatch(() -> issued, pointer, authorize, admitted -> {
            try {
                claim.calls().execute(peer, window);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            throw new IllegalStateException("Lost response");
        })).isInstanceOf(IllegalStateException.class).hasMessage("Lost response");
        var recovered = new RetainedStageFileRuns(1, journal).endpoints();
        var recoveredClose = endpoint(recovered, RetainedStageFileExchange.CLOSE);
        assertThatThrownBy(() -> recoveredClose.calls().execute(other, window)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> endpoint(recovered, RetainedStageFileExchange.CLAIM).calls().execute(peer, window))
                .isInstanceOf(IllegalArgumentException.class);
        recoveredClose.calls().execute(peer, window).read(RetainedStageFileExchange.Acknowledged.class).require(window);
        cancellationBeforeGrantIsNotAWorkerClose(issued, pointer, peer, window);
        failureBeforeGrantStopsOnlyTheOriginalClaim(issued, pointer, peer, window, true);
        failureBeforeGrantStopsOnlyTheOriginalClaim(issued, pointer, peer, window, false);
        // Exercise the real HTTPS listener and strictly bounded frame, with test-enrolled peers only.
        try (var ca = new TestTlsAuthority(directory)) {
            var tls = TestHttpsEndpoint.serverContext(ca.root(), ca.issue("coordinator", "localhost", false));
            var settings = new CompactionStageControlTransport.Settings(new InetSocketAddress("localhost", 0),
                    tls, 4, 2, 4, Duration.ofSeconds(2));
            try (var server = CompactionStageControlTransport.start(settings,
                    (session, token) -> "Bearer fixture".equals(token) ? Optional.of(peer) : Optional.empty(),
                    endpoints)) {
                var client = HttpClient.newBuilder().sslContext(TestHttpsEndpoint.trustContext(ca.root())).build();
                int port = server.address().getPort();
                assertThat(exchange(client, port, RetainedStageFileExchange.CLAIM, "unregistered", window)
                        .statusCode()).isEqualTo(403);
                var returned = reader.dispatch(() -> issued, pointer, authorize, admitted -> {
                    try {
                        var opened = exchange(client, port, RetainedStageFileExchange.CLAIM, "fixture", window);
                        assertThat(opened.statusCode()).isEqualTo(200);
                        var decoded = CompactionStageFrames.read(new java.io.ByteArrayInputStream(opened.body()),
                                RetainedStageFileExchange.MAX_BYTES, RetainedStageFileExchange.Opened.class);
                        assertThat(decoded.require(window)).isEqualTo(assignment);
                        assertThat(exchange(client, port, RetainedStageFileExchange.CHECK, "fixture", window)
                                .statusCode()).isEqualTo(200);
                        assertThat(exchange(client, port, RetainedStageFileExchange.CLOSE, "fixture", window)
                                .statusCode()).isEqualTo(200);
                        return bytes;
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Private FILE test interrupted", interrupted);
                    }
                });
                assertThat(returned.content()).containsExactly(3, 5);
            }
        }

    }

    private static void failureBeforeGrantStopsOnlyTheOriginalClaim(RetainedStageFileIssuer.Issued issued,
            ExactManagedFileReference reference, IssuedCompactionStages.Peer peer,
            RetainedStageFileWindow window, boolean lostClaimReply) {
        var claimed = new AtomicBoolean();
        var stopped = new AtomicBoolean();
        var interrupted = new IllegalStateException(lostClaimReply ? "Lost claim reply" : "Revoked after claim");
        var pending = new IllegalStateException("Stop not confirmed");
        var runs = new RetainedStageFileRuns(1, new RetainedStageFileRuns.Journal() {
            @Override
            public void claim(IssuedCompactionStages.Peer caller, RetainedStageFileWindow requested) {
                assertThat(claimed.compareAndSet(false, true)).isTrue();
                if (lostClaimReply) throw interrupted;
            }

            @Override
            public void stopBeforeGrant(IssuedCompactionStages.Peer caller, RetainedStageFileWindow requested) {
                assertThat(caller).isEqualTo(peer);
                assertThat(requested).isEqualTo(window);
                assertThat(stopped.compareAndSet(false, true)).isTrue();
                if (lostClaimReply) throw pending;
            }

            @Override
            public void close(IssuedCompactionStages.Peer caller, RetainedStageFileWindow requested) {
                throw new AssertionError("No grant was handed to the Worker");
            }
        });
        var claim = endpoint(runs.endpoints(), RetainedStageFileExchange.CLAIM);
        assertThatThrownBy(() -> runs.dispatch(() -> issued, reference, ignored -> {
            if (claimed.get()) throw interrupted;
        }, ignored -> {
            try {
                claim.calls().execute(peer, window);
                throw new AssertionError("The caller must not receive a grant");
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        })).isSameAs(interrupted);
        assertThat(stopped).isTrue();
        if (lostClaimReply) assertThat(interrupted.getSuppressed()).containsExactly(pending);
    }

    private static void cancellationBeforeGrantIsNotAWorkerClose(RetainedStageFileIssuer.Issued issued,
            ExactManagedFileReference reference, IssuedCompactionStages.Peer peer,
            RetainedStageFileWindow window) {
        var sent = new CompletableFuture<Void>();
        var persisted = new CompletableFuture<Void>();
        var removed = new CompletableFuture<Void>();
        var stopped = new AtomicBoolean();
        var runs = new RetainedStageFileRuns(1, new RetainedStageFileRuns.Journal() {
            @Override
            public void claim(IssuedCompactionStages.Peer caller, RetainedStageFileWindow requested) {
                persisted.complete(null);
                removed.orTimeout(5, TimeUnit.SECONDS).join();
            }

            @Override
            public void stopBeforeGrant(IssuedCompactionStages.Peer caller, RetainedStageFileWindow requested) {
                assertThat(caller).isEqualTo(peer);
                assertThat(requested).isEqualTo(window);
                assertThat(stopped.compareAndSet(false, true)).isTrue();
            }

            @Override
            public void close(IssuedCompactionStages.Peer caller, RetainedStageFileWindow requested) {
                throw new AssertionError("No Worker received this grant");
            }
        });
        var dispatch = CompletableFuture.runAsync(() -> {
            try {
                runs.dispatch(() -> issued, reference, ignored -> {}, ignored -> {
                    sent.complete(null);
                    persisted.orTimeout(5, TimeUnit.SECONDS).join();
                    throw new IllegalStateException("Cancelled dispatch");
                });
            } finally {
                removed.complete(null);
            }
        });
        sent.orTimeout(5, TimeUnit.SECONDS).join();
        var claim = endpoint(runs.endpoints(), RetainedStageFileExchange.CLAIM);
        assertThatThrownBy(() -> claim.calls().execute(peer, window))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exited before claim");
        assertThatThrownBy(dispatch::join).hasRootCauseMessage("Cancelled dispatch");
        assertThat(stopped).isTrue();
    }

    private static HttpResponse<byte[]> exchange(HttpClient client, int port, String path, String token,
            RetainedStageFileWindow window) throws IOException, InterruptedException {
        return client.send(HttpRequest.newBuilder(URI.create("https://localhost:" + port + path))
                .header("Authorization", "Bearer " + token).header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(5)).POST(HttpRequest.BodyPublishers.ofByteArray(
                        CompactionStageFrames.write(window, RetainedStageFileWindow.MAX_REQUEST_BYTES))).build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    @SuppressWarnings("unchecked")
    private static CompactionStageControlTransport.Endpoint<RetainedStageFileWindow> endpoint(
            List<CompactionStageControlTransport.Endpoint<?>> endpoints, String path) {
        return (CompactionStageControlTransport.Endpoint<RetainedStageFileWindow>) endpoints.stream()
                .filter(endpoint -> endpoint.path().equals(path)).findFirst().orElseThrow();
    }
}
