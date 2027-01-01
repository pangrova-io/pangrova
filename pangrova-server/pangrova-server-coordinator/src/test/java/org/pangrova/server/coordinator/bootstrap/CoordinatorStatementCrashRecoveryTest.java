package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWorkAction;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.server.coordinator.http.endpoint.LiveReceiptRecovery;
import org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBaseTest;
import org.pangrova.transport.client.FlightResultFetcher;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Local locator integrity and the --query-recovery real three-process registration scenario. */
public final class CoordinatorStatementCrashRecoveryTest {
    public static final String OWNER = "crash-owner";
    private static final Duration LIMIT = Duration.ofSeconds(60);

    @Test
    void onlyTheSameExclusiveLedgerCanRecoverTheExactOperation(@TempDir Path directory) throws Exception {
        var original = ProcessIncarnationStore.open(directory.resolve("owner"));
        ExecutionOwnerMutationRequest request;
        try {
            var store = new CoordinatorReservations(original);
            var id = original.identity();
            request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId("same-operation")
                    .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                    .setReserveCoordinatorWork(ExecutionCoordinatorWorkAction.newBuilder()
                            .setDomainId(id.ownershipDomainId()).setExpected(ExecutionExpectedOwner.newBuilder()
                                    .setOwnerId(OWNER).setOwnerIncarnation(id.incarnationId())
                                    .setVersion(1).setFencingToken(4))).build();
            store.save(request);
            assertThat(store.pending()).isFalse();
            assertThatThrownBy(() -> ProcessIncarnationStore.open(directory.resolve("owner")))
                    .isInstanceOf(IllegalStateException.class);
        } finally {
            original.closeAfterDrain(() -> {});
        }
        var foreign = ProcessIncarnationStore.open(directory.resolve("foreign"));
        try {
            var location = Path.of("coordinator-reservations", "4.reservation");
            Files.createDirectory(directory.resolve("foreign").resolve(location.getParent()),
                    java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                            java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")));
            Files.copy(directory.resolve("owner").resolve(location), directory.resolve("foreign").resolve(location));
            assertThatThrownBy(() -> new CoordinatorReservations(foreign))
                    .isInstanceOf(java.io.UncheckedIOException.class);
        } finally {
            foreign.closeAfterDrain(() -> {});
        }
        var successor = ProcessIncarnationStore.open(directory.resolve("owner"));
        try {
            var store = new CoordinatorReservations(successor);
            assertThat(store.next()).isEqualTo(request);
            store.resolved(request);
            assertThat(store.pending()).isFalse();
        } finally {
            successor.closeAfterDrain(() -> {});
        }
    }

    /** Runs in the independent owner JVM. Only the parent can terminate it after the terminal publication. */
    public static void awaitCrash(LiveMetaQueryHost.Configuration configuration, String peer, Path ready)
            throws Exception {
        try (var issuer = new SignedOidcIssuer()) {
            LiveMetaQueryHost.withHost(OWNER, configuration, new LiveReceiptRecovery(peer), 0,
                    UUID.randomUUID().toString(), List.of(), issuer, (host, identity, signer) -> {
                        String id = submitUnconsumed(host, signer);
                        var work = ownership(host, id).getOwner().getCoordinatorWork();
                        assertThat(work.getIncarnationId()).isEqualTo(identity.getIncarnation());
                        assertThat(work.getExited()).isFalse();
                        var staged = Files.writeString(ready.resolveSibling("pending-query"), id);
                        Files.move(staged, ready, StandardCopyOption.ATOMIC_MOVE);
                        host.awaitShutdown();
                        throw new AssertionError("Expected process kill while Flight result was held");
                    });
        }
    }

    /** Enrollment uses three distinct mTLS leaves. The replacement alone reopens the original ledger. */
    public static void verify(LiveMetaQueryHost.Configuration observer, LiveMetaQueryHost.Configuration successor,
            String query) throws Exception {
        var workerKey = UUID.randomUUID().toString();
        var receipts = new LiveReceiptRecovery(UUID.randomUUID().toString());
        var prior = ProcessIncarnationStore.readPublishedIdentity(successor.directory().resolve(OWNER));
        try (var issuer = new SignedOidcIssuer()) {
            LiveMetaQueryHost.withHost("foreign-observer", observer, receipts, 0, workerKey, List.of(), issuer,
                    (foreign, ignored, signer) -> {
                        await().atMost(LIMIT).until(() -> {
                            var observation = ownership(foreign, query);
                            var current = observation.getOwner();
                            assertThat(current.getRetired()).isFalse();
                            assertThat(current.getCoordinatorWork().getExited()).isFalse();
                            assertThat(current.getCoordinatorWork().getDomainId()).isEqualTo(prior.ownershipDomainId());
                            assertThat(current.getAnchor().getOwnerIncarnation()).isEqualTo(prior.incarnationId());
                            return !MetaWireCodec.decodeInstant(current.getAnchor().getExpiresAt())
                                    .isAfter(MetaWireCodec.decodeInstant(observation.getObservedAt()));
                        });
                        var original = ownership(foreign, query).getOwner();
                        SignedOidcCoordinatorTestBaseTest.requireExhausted(foreign, signer);
                        var running = LiveMetaQueryHost.withHost(OWNER, successor, receipts, 0, workerKey, List.of(),
                                issuer, (host, identity, ownerIssuer) -> {
                                    assertThat(identity.getIncarnation()).isNotEqualTo(prior.incarnationId());
                                    await().atMost(LIMIT).until(() -> ownership(foreign, query).getOwner().getRetired());
                                    var closed = ownership(foreign, query).getOwner();
                                    assertThat(closed.getAnchor().getOwnerIncarnation())
                                            .isEqualTo(identity.getIncarnation());
                                    assertThat(closed.getCoordinatorWork()).isEqualTo(
                                            original.getCoordinatorWork().toBuilder().setExited(true).build());
                                    assertThat(closed.getAnchor().getFencingToken())
                                            .isGreaterThan(original.getAnchor().getFencingToken());
                                    assertThat(closed.getAnchor().getExpiresAt())
                                            .isEqualTo(closed.getAnchor().getAcquiredAt());
                                    assertLiveDrain(host, foreign, signer);
                                    return host;
                                });
                        assertThat(running.isStarted()).isFalse();
                        SignedOidcCoordinatorTestBaseTest.requireAdmission(foreign, signer);
                        return foreign;
                    });
        }
    }

    static ExecutionOwnershipObservation ownership(CoordinatorBootstrap host, String id) {
        var response = host.metaRuntime().executionOwner(CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS)
                .read(id, Instant.now().plusSeconds(5));
        assertThat(response.hasObservation()).isTrue();
        assertThat(response.getObservation().hasOwner()).isTrue();
        var owner = response.getObservation().getOwner();
        assertThat(owner.getQueryTenant()).isEqualTo(LiveMetaQueryHost.TENANT);
        assertThat(owner.hasCoordinatorWork()).isTrue();
        return response.getObservation();
    }

    private static String base(CoordinatorBootstrap host) {
        return "http://127.0.0.1:" + host.getHttpPort() + "/v1/query/";
    }

    static String submitUnconsumed(CoordinatorBootstrap host, SignedOidcIssuer issuer) throws Exception {
        var client = HttpClient.newHttpClient();
        var token = issuer.token("pangrova", true, "lake-owner");
        var request = LiveMetaQueryHost.bearer(HttpRequest.newBuilder(URI.create(base(host) + "submit")), token)
                .header("Idempotency-Key", UUID.randomUUID().toString()).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SHOW CATALOGS\"}"));
        var receipt = JsonMapperFactory.shared().readValue(LiveMetaQueryHost.execute(client, request, 200),
                SubmitQueryResponse.class);
        assertThat(receipt.resultDisposition()).isEqualTo(ResultDisposition.PENDING);
        var state = base(host) + receipt.queryId() + "/state";
        var stateMachine = host.getQueryManager().getStateMachine(receipt.queryId());
        assertThat(stateMachine).isNotNull();
        await().atMost(LIMIT).untilAsserted(() -> {
            var terminal = LiveMetaQueryHost.readState(client, state + "?history=true", token);
            assertThat(terminal.state()).isEqualTo("FINISHED");
            var event = stateMachine.journalEvent(org.pangrova.query.api.enums.QueryState.FINISHED, () -> {
                throw new AssertionError("Missing durable terminal query event");
            });
            assertThat(event.terminalOutcome()).isNotNull();
            assertThat(event.terminalOutcome().resultDisposition()).isEqualTo(ResultDisposition.UNAVAILABLE);
        });
        var ready = LiveMetaQueryHost.readState(client, state, token);
        assertThat(ready.resultEndpoint()).isNotNull();
        assertThat(ready.drained()).isFalse();
        return receipt.queryId();
    }

    private static void assertLiveDrain(CoordinatorBootstrap host, CoordinatorBootstrap observer,
            SignedOidcIssuer issuer) throws Exception {
        var query = submitUnconsumed(host, issuer);
        var state = host.getQueryManager().getStateMachine(query);
        assertThat(state.status().drained()).isFalse();
        assertThat(ownership(observer, query).getRetirementReady()).isFalse();
        SignedOidcCoordinatorTestBaseTest.requireExhausted(observer, issuer);
        var client = HttpClient.newHttpClient();
        String path = base(host) + query + "/state";
        var token = issuer.token("pangrova", true, "lake-owner");
        var pending = LiveMetaQueryHost.readState(client, path, token);
        try (var fetcher = new FlightResultFetcher();
             var cursor = fetcher.open(state.status().endpoint(), System.currentTimeMillis() + 5_000)) {
            assertThat(cursor.next()).isFalse();
        }
        await().atMost(LIMIT).until(state::physicalCleanupApplied);
        await().atMost(LIMIT).until(() -> ownership(observer, query).getOwner().getRetired());
        var drained = LiveMetaQueryHost.readState(client, path, token);
        assertThat(drained.drained()).isTrue();
        assertThat(drained.version()).isGreaterThan(pending.version());
        assertThat(LiveMetaQueryHost.readState(client, path, token)).isEqualTo(drained);
        assertThat(host.isStarted()).isTrue();
        assertThat(observer.isStarted()).isTrue();
    }
}
