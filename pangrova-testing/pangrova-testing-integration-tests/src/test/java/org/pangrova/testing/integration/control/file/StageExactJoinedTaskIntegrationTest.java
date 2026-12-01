package org.pangrova.testing.integration.control.file;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.ext.ContextResolver;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.flywaydb.core.Flyway;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.blob.OssObjectStoreAccessorProvider;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.protocol.rest.copy.preparation.PrepareCopySourceResponse;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.storage.ExactManagedPublicationCodec;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.query.api.enums.ExecutionOwnerLossReason;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper;
import org.pangrova.server.coordinator.http.endpoint.file.StageExactPublicationResource;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.copy.CopySourceReadClient;
import org.pangrova.worker.copy.CopyStageLeases;
import org.pangrova.worker.copy.SourceObjectAccess;
import org.pangrova.worker.copy.StageExactImportSourceCommand;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Private typed Worker task, original issued journal, actual PostgreSQL and official OSS TLS. */
class StageExactJoinedTaskIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final String MIME = "application/octet-stream";
    private static final int PART_BYTES = 8 * 1024 * 1024;

    private enum Action { PUBLISH, REPLAY, CANCEL }

    @TempDir
    java.nio.file.Path directory;

    @Test
    void singleOriginalWorkerResultClosesOnlyExactAttemptAndReplaysWithoutProviderIo() throws Exception {
        run(new byte[]{19, 21, 36}, 2, false, true);
    }

    @Test
    void multipartOriginalWorkerResultClosesOnlyExactAttemptAndReplaysWithoutProviderIo() throws Exception {
        byte[] bytes = new byte[PART_BYTES + 137];
        Arrays.fill(bytes, 0, PART_BYTES, (byte) 17);
        Arrays.fill(bytes, PART_BYTES, bytes.length, (byte) 21);
        run(bytes, 1, false, false);
    }

    @Test
    void cancelledBeforeWorkerIoClosesFailureWithoutInventingASelectionAndCanReopen() throws Exception {
        run(new byte[]{19, 21, 36}, 1, true, false);
    }

    private void run(byte[] bytes, int jobs, boolean cancelFirst, boolean upgradePending) throws Exception {
        var db = upgradePending ? SharedPostgres.isolatedDataSource() : MigratedPostgres.create();
        if (upgradePending) {
            var predecessor = Flyway.configure().dataSource(db).locations("classpath:db/migration")
                    .target("213").load();
            predecessor.migrate();
            assertThat(predecessor.info().current().getVersion().getVersion()).isEqualTo("213");
        }
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var accessor = uploader.accessor(incoming.profile());
            String name = "media/source file.bin";
            var revision = accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(bytes),
                    bytes.length, null);
            accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(new byte[bytes.length]),
                    bytes.length, null);
            var source = new StageImportManifest.Source(name, revision.versionId(),
                    accessor.statRevision(incoming, revision).etag(), bytes.length);
            var content = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes),
                    bytes.length);
            UUID priorWinner = null;
            for (int index = 0; index < jobs; index++) {
                var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                        incoming.profile().name(), source, content, 120_000, false);
                if (cancelFirst) {
                    assertCancelled(db, http, incoming, issued);
                    // Reopen the same immutable source after the real unsuccessful Worker has joined.
                    var old = issued.attempt();
                    issued = StageOriginalLateReceiptIntegrationTest.issueExistingSource(db, old.store(), old.jobs(),
                            old.manifest(), old.owner(), source, content, 120_000, false);
                }
                UUID winner = runIssued(db, http, incoming, issued, bytes.length, content, priorWinner,
                        upgradePending && index == 0);
                if (priorWinner != null) assertThat(winner).isEqualTo(priorWinner);
                priorWinner = winner;
            }
            assertThat(http.writes()).isEqualTo(bytes.length > PART_BYTES ? 2 : 2 + jobs);
            assertThat(http.multipartCompletions()).isEqualTo(bytes.length > PART_BYTES ? jobs : 0);
        }
    }

    private void assertCancelled(DataSource db, StageExactOssFixture http, ObjectLocation incoming,
            StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued) throws Exception {
        int providerRequests = http.requestCount();
        var request = request(issued);
        // The actual in-process admission is sealed and drained before I/O, so no source ticket
        // need be redeemed; the result is the original canonical joined cancellation.
        var result = worker(http, incoming, request, "http://127.0.0.1:1", UUID.randomUUID().toString(),
                Action.CANCEL, null);
        assertThat(PrepareCopySourceResponse.from(result).resultFor(request)).isEqualTo(result);
        assertThat(result.getIoJoined()).isTrue();
        assertThat(result.hasSource()).isFalse();
        assertThat(result.getError().getCode()).isEqualTo("COPY_PREPARATION_SEALED");
        var attempt = issued.attempt();
        attempt.store().join(attempt.request(), result.toByteArray(), false, USER, attempt.owner());
        var state = attempt.store().read(attempt.manifest().importId(), attempt.manifest().sha256(),
                USER, attempt.owner());
        assertThat(state.prepared()).isEmpty();
        assertThat(state.joinedSources()).isEmpty();
        assertThat(state.published()).isEmpty();
        assertThat(http.requestCount()).isEqualTo(providerRequests);
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM stage_import_exact_joined_selections j
                JOIN stage_import_copy_admissions a USING(nonce_sha256) WHERE a.import_id=?
                """)) {
            query.setObject(1, attempt.manifest().importId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
            }
        }
    }

    private UUID runIssued(DataSource db, StageExactOssFixture http, ObjectLocation incoming,
            StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued, int bytes,
            BlobObjectId content, UUID priorWinner, boolean upgradePending) throws Exception {
        var request = request(issued);
        String secret = UUID.randomUUID().toString();
        try (var auth = new AuthenticationManager(List.of())) {
            var resources = new ResourceConfig();
            resources.register(new AuthenticationFilter(auth, secret));
            var anchorStore = new JdbcExecutionAnchorStore(db);
            resources.register(new StageExactPublicationResource(issued.attempt().store(),
                    execution -> anchorStore.current(execution).orElseThrow(
                            () -> new ExecutionOwnerLostException(ExecutionOwnerLossReason.ABSENT))));
            resources.register(new SourceProjection(issued, request.source(), incoming));
            resources.register(CoordinatorExceptionMapper.class);
            resources.register(JacksonFeature.class);
            resources.register(new ContextResolver<ObjectMapper>() {
                @Override public ObjectMapper getContext(Class<?> type) { return JsonMapperFactory.create(); }
            });
            var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            handler.setContextPath("/");
            handler.addServlet(new ServletHolder(new ServletContainer(resources)), "/*");
            var server = EmbeddedHttpServerFactory.create(new InetSocketAddress("127.0.0.1", 0), handler, 16);
            try {
                server.start();
                String coordinator = "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server);
                var result = worker(http, incoming, request, coordinator, secret, Action.PUBLISH, null);
                if (upgradePending) {
                    // The original selected physical object predates the witness, but the actual live
                    // Worker result is now joined under the new authority, not inferred or backfilled.
                    var delta = Flyway.configure().dataSource(db).locations("classpath:db/migration")
                            .target("214").load();
                    assertThat(delta.migrate().migrationsExecuted).isOne();
                    delta.validate();
                    assertThat(delta.migrate().migrationsExecuted).isZero();
                    var current = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
                    current.migrate();
                    current.validate();
                    assertThat(current.migrate().migrationsExecuted).isZero();
                }
                UUID winner = requireJoined(db, issued, request, result, content, priorWinner);
                assertThat(result.getUsage().getObjectStoreReadBytes()).isEqualTo(2L * bytes);
                assertThat(result.getUsage().getObjectStoreWriteBytes()).isEqualTo(bytes);
                assertThat(result.getUsage().getSpillBytes()).isEqualTo(bytes);
                int requests = http.requestCount();
                var replay = worker(http, incoming, request, coordinator, secret, Action.REPLAY, result);
                assertThat(replay).isEqualTo(result);
                assertThat(requireJoined(db, issued, request, replay, content, priorWinner)).isEqualTo(winner);
                assertThat(http.requestCount()).isEqualTo(requests);
                return winner;
            } finally {
                server.stop();
            }
        }
    }

    private static PrepareStageImportRequest request(StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued) {
        var request = issued.attempt().request();
        var attempt = request.attempt();
        var scope = new StageImportSourceHttp.Scope("tenant", "alice", request.importId(), request.manifestSha256(),
                request.sourceSha256(), attempt.executionId(), attempt.taskId(), attempt.workerId(),
                attempt.workerAdmissionDomain(), attempt.workerIncarnation(), attempt.ownerId(),
                attempt.ownerIncarnation(), attempt.fencingToken(), attempt.controlEpoch(), attempt.deadlineEpochMs(),
                attempt.publicationMode(), attempt.cleanupOnly());
        return PrepareStageImportRequest.from(issued.command(),
                new StageImportSourceHttp.Request(request.ticket().bearer(), scope, attempt.admissionSha256()));
    }

    private static UUID requireJoined(DataSource db, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
            PrepareStageImportRequest request, SourcePreparationResult result, BlobObjectId content, UUID priorWinner)
            throws Exception {
        assertThat(result.hasSource()).isTrue();
        assertThat(result.getIoJoined()).isTrue();
        assertThat(PrepareCopySourceResponse.from(result).resultFor(request)).isEqualTo(result);
        var attempt = issued.attempt();
        var selected = attempt.store().exactSelection(attempt.request(), USER, attempt.owner()).orElseThrow();
        assertThat(ExactManagedPublicationCodec.decode(result.getSource()))
                .isEqualTo(new ExactManagedPublicationCodec.Identity(selected.publicationId(), selected.revision()));
        assertThat(selected.object()).isEqualTo(content);
        assertThat(result.getSource().getManagedObjectUri()).isEmpty();
        assertThat(result.getSource().getGovernedFileUri()).isEmpty();
        attempt.store().join(attempt.request(), result.toByteArray(), true, USER, attempt.owner());
        var state = attempt.store().current(attempt.request(), USER, attempt.owner());
        assertThat(state.prepared()).containsExactly(attempt.receipt());
        assertThat(state.verified()).isEmpty();
        assertThat(state.joinedSources()).isEmpty();
        assertThat(state.writeBinding()).isEmpty();
        assertThat(state.published()).isEmpty();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT a.closed_kind,a.closed_succeeded,a.closed_result_bytes,
                       j.candidate_publication_id,j.selected_publication_id,j.closed_result_sha256
                FROM stage_import_copy_admissions a JOIN stage_import_exact_joined_selections j USING(nonce_sha256)
                WHERE a.import_id=? AND a.task_id=?
                """)) {
            query.setObject(1, attempt.manifest().importId());
            query.setString(2, attempt.request().attempt().taskId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("RESULT");
                assertThat(rows.getBoolean(2)).isTrue();
                assertThat(rows.getBytes(3)).isEqualTo(result.toByteArray());
                UUID candidate = rows.getObject(4, UUID.class);
                UUID winner = rows.getObject(5, UUID.class);
                assertThat(winner).isEqualTo(selected.publicationId());
                assertThat(rows.getString(6)).isEqualTo(Sha256Digests.sha256Hex(result.toByteArray()));
                if (priorWinner == null) assertThat(candidate).isEqualTo(winner);
                else {
                    assertThat(candidate).isNotEqualTo(winner);
                    assertThat(winner).isEqualTo(priorWinner);
                }
                assertThat(rows.next()).isFalse();
                return winner;
            }
        }
    }

    private SourcePreparationResult worker(StageExactOssFixture http, ObjectLocation incoming,
            PrepareStageImportRequest request, String coordinator, String secret, Action action,
            SourcePreparationResult previous) throws Exception {
        var log = Files.createTempFile(directory, "joined-worker-", ".log");
        var output = Files.createTempFile(directory, "joined-result-", ".pb");
        String executable = java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var process = new ProcessBuilder(executable, "-cp", cp, StageExactJoinedTaskIntegrationTest.class.getName())
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            try (var input = new DataOutputStream(process.getOutputStream())) {
                input.writeUTF(coordinator);
                input.writeUTF(secret);
                input.writeUTF(incoming.profile().endpoint());
                input.writeUTF(http.trustRoot().toString());
                input.writeUTF(directory.resolve("worker-draft").toString());
                input.writeUTF(output.toString());
                input.writeUTF(JsonMapperFactory.create().writeValueAsString(request));
                input.writeUTF(action.name());
                if (action == Action.REPLAY) {
                    byte[] bytes = previous.toByteArray();
                    input.writeInt(bytes.length);
                    input.write(bytes);
                }
            }
            assertThat(process.waitFor(75, TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).as("Worker output: %s", log).isZero();
            return SourcePreparationResult.parseFrom(Files.readAllBytes(output));
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    /** Real Worker process without a database connection; the original task is delivered over its owned pipe. */
    public static void main(String[] args) throws Exception {
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).setLevel(Level.WARN);
        ((Logger) LoggerFactory.getLogger("org.apache.hc.client5.http")).setLevel(Level.WARN);
        try (var input = new DataInputStream(System.in)) {
            var client = CopySourceReadClient.forLoopbackTest(input.readUTF(), input.readUTF());
            String endpoint = input.readUTF();
            var trust = java.nio.file.Path.of(input.readUTF());
            var staging = java.nio.file.Path.of(input.readUTF());
            var output = java.nio.file.Path.of(input.readUTF());
            var request = JsonMapperFactory.create().readValue(input.readUTF(), PrepareStageImportRequest.class);
            Action action = Action.valueOf(input.readUTF());
            var destination = new ObjectLocation(new StorageProfile("managed", StorageType.OSS, "test-bucket",
                    "managed", endpoint, "cn-hangzhou", Map.of(),
                    Map.of("path-style-access", "true", "sse-type", "AES256")), "managed");
            Supplier<OssObjectStoreAccessorProvider> providers = () -> provider(trust);
            var command = new StageExactImportSourceCommand(client, SourceObjectAccess.forLoopbackTest(type -> {
                if (type != StorageType.OSS) throw new IllegalArgumentException("Fixture provider");
                return providers.get();
            }), destination, providers::get, staging, 2L * PART_BYTES, Duration.ofSeconds(60), Set.of(MIME));
            try (var leases = new CopyStageLeases(command, null)) {
                SourcePreparationResult result;
                if (action == Action.REPLAY) {
                    var prior = SourcePreparationResult.parseFrom(input.readNBytes(input.readInt()));
                    result = leases.replay(request, prior.getUsage(), prior.getError(), true);
                } else if (action == Action.CANCEL) {
                    var admitted = leases.admit(request);
                    admitted.cancel();
                    result = admitted.drain().orElseThrow();
                } else {
                    result = leases.admit(request).execute(request);
                }
                Files.write(output, result.toByteArray());
            }
        }
    }

    private static OssObjectStoreAccessorProvider provider(java.nio.file.Path root) {
        try {
            return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                    TestHttpsEndpoint.trustContext(root));
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot create isolated SDK provider", failure);
        }
    }

    /**
     * Test-only current source projection for the official OSS TLS oracle. Actual production public Stage
     * eligibility stays S3; this fixture uses the existing exact durable nonce/current authority and no new route.
     */
    @Path("/v1/internal/stage-import-source")
    public static final class SourceProjection {
        private final StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued;
        private final StageImportSourceHttp.Request wire;
        private final ObjectLocation incoming;

        SourceProjection(StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
                StageImportSourceHttp.Request wire, ObjectLocation incoming) {
            this.issued = issued;
            this.wire = wire;
            this.incoming = incoming;
        }

        @POST
        @Path("/redeem")
        public StageImportSourceHttp.Redemption redeem(StageImportSourceHttp.Request request,
                @Context ContainerRequestContext context) {
            requireCurrent(request, context);
            var actual = issued.attempt();
            actual.store().redeem(actual.request(), USER, actual.owner());
            return current(request, context);
        }

        @POST
        @Path("/current")
        public StageImportSourceHttp.Redemption current(StageImportSourceHttp.Request request,
                @Context ContainerRequestContext context) {
            requireCurrent(request, context);
            var actual = issued.attempt();
            var state = actual.store().current(actual.request(), USER, actual.owner());
            var manifest = state.manifest();
            var source = manifest.requireSource(actual.request().sourceSha256());
            var profile = incoming.profile();
            var prepared = state.prepared().stream().filter(value -> value.sourceSha256().equals(source.sha256()))
                    .findFirst().map(value -> new StageImportSourceHttp.Receipt(value.sourceSha256(),
                            value.object().tenantScope(), value.object().checksum(), value.object().size(),
                            value.backendSha256(), value.mimeType(), null)).orElse(null);
            return new StageImportSourceHttp.Redemption(new StageImportSourceHttp.Profile(profile.name(),
                    profile.type(), profile.bucket(), profile.prefix(), profile.endpoint(), profile.region(),
                    profile.addressingMode(), manifest.profileIncarnation().toString(), manifest.profileRevision()),
                    new StageImportSourceHttp.Source(incoming.baseKey(), source.relativePath(), source.immutableVersion(),
                            source.etag(), source.sizeBytes(), MIME), manifest.backendSha256(), prepared, List.of());
        }

        private void requireCurrent(StageImportSourceHttp.Request request, ContainerRequestContext context) {
            AuthenticationFilter.requireInternalServiceIdentity(context);
            if (!wire.equals(request)) throw new AccessDeniedException("Different original fixture task");
        }
    }
}
