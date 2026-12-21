package org.pangrova.testing.integration.control.file;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.ext.ContextResolver;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.protocol.rest.file.StageExactPublicationHttp;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.enums.ExecutionOwnerLossReason;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper;
import org.pangrova.server.coordinator.http.endpoint.file.StageExactPublicationResource;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.copy.CopyPreparation;
import org.pangrova.worker.copy.CopySourceReadClient;
import org.pangrova.worker.copy.RemoteStageExactMultipartPublication;
import org.pangrova.worker.copy.RemoteStageExactSinglePublication;
import org.pangrova.worker.copy.StageExactSourcePublisher;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Separate Worker process, authenticated Coordinator HTTP, PostgreSQL and official OSS TLS. */
@Execution(ExecutionMode.SAME_THREAD)
class StageExactPublicationTransportIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final String SUCCESS = "ACTIVE_EXACT_WORKER_COMPLETE";
    private static final String STOPPED = "JOINED_FIRST_PART_STOPPED";
    private static final int PART_BYTES = 8 * 1024 * 1024;
    private static final int READBACK_WINDOW_BYTES = 64 * 1024 * 1024;

    @TempDir Path directory;

    @Test
    void separateWorkerPublishesOriginalHistoricalSourceAcrossActiveChannel() throws Exception {
        run(new byte[]{11, 22, 33}, false, false);
    }

    @Test
    void separateWorkerPublishesCanonicalEmptySourceAcrossActiveChannel() throws Exception {
        run(new byte[0], false, false);
    }

    @Test
    void originalResponseAfterOwnerYieldRemainsHeldWithoutRemoteSelectionOrLateObservation() throws Exception {
        run(new byte[]{11, 22, 33}, true, false);
    }

    @Test
    void separateWorkerPublishesMultipartWithActualFrozenCursorPages() throws Exception {
        run(multipartBytes(), false, false);
    }

    @Test
    void separateBoundedWorkerPublishesLargeOriginalAndReadsRetainedSelection() throws Exception {
        byte[] bytes = new byte[9 * PART_BYTES + 137];
        for (int window = 0; window < 10; window++) {
            Arrays.fill(bytes, window * PART_BYTES, Math.min(bytes.length, (window + 1) * PART_BYTES),
                    (byte) (17 + window));
        }
        run(bytes, false, false);
    }

    @Test
    void separateWorkerResumesOnlyUntouchedPartOfDrainedOriginalUpload() throws Exception {
        run(multipartBytes(), false, true);
    }

    @Test
    void maximumReceiptMetadataPagesFitExistingInternalResponseCapWithoutPayload() throws Exception {
        // Pure control-contract oracle: 10,000 legal maximum-size ETag metadata values,
        // not a provider write, not durable receipts, and not a large-object payload benchmark.
        var candidates = new ArrayList<UploadedPart>();
        for (int i = 1; i <= 10_000; i++) {
            candidates.add(new UploadedPart(i, "\"".repeat(1024), PART_BYTES));
        }
        var mapper = JsonMapperFactory.create();
        int after = 0;
        int pages = 0;
        while (after < candidates.size()) {
            var page = StageExactMultipartPublication.PartPage.bounded(after, candidates.size(),
                    candidates.subList(after, Math.min(candidates.size(), after + StageExactMultipartPublication.MAX_PAGE_ITEMS)));
            var wire = new StageExactPublicationHttp.PartPage(page.afterPart(), page.totalParts(),
                    page.parts().stream().map(part -> new StageExactPublicationHttp.PartReceipt(
                            part.partNumber(), part.etag(), part.size())).toList());
            assertThat(mapper.writeValueAsBytes(wire).length).isLessThan(64 * 1024);
            assertThat(page.parts()).containsExactlyElementsOf(candidates.subList(after, page.nextAfter()));
            assertThat(page.nextAfter()).isGreaterThan(after);
            after = page.nextAfter();
            pages++;
        }
        assertThat(after).isEqualTo(10_000);
        assertThat(pages).isGreaterThan(128);
    }

    private static byte[] multipartBytes() {
        var bytes = new byte[PART_BYTES + 137];
        Arrays.fill(bytes, 0, PART_BYTES, (byte) 19);
        Arrays.fill(bytes, PART_BYTES, bytes.length, (byte) 29);
        return bytes;
    }

    private void run(byte[] bytes, boolean yield, boolean resume) throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var accessor = uploader.accessor(incoming.profile());
            String name = "media/source-file.bin";
            var original = accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(bytes),
                    bytes.length, null);
            accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(new byte[bytes.length]),
                    bytes.length, null);
            var source = new StageImportManifest.Source(name, original.versionId(),
                    accessor.statRevision(incoming, original).etag(), bytes.length);
            var content = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes),
                    bytes.length);
            var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                    incoming.profile().name(), source, content, 120_000);
            var attempt = issued.attempt();
            var anchorStore = new JdbcExecutionAnchorStore(db);
            String secret = UUID.randomUUID().toString();
            try (var auth = new AuthenticationManager(List.of())) {
                var resources = new ResourceConfig();
                resources.register(new AuthenticationFilter(auth, secret));
                resources.register(new StageExactPublicationResource(attempt.store(),
                        execution -> anchorStore.current(execution).orElseThrow(
                                () -> new ExecutionOwnerLostException(ExecutionOwnerLossReason.ABSENT))));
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
                    var effective = resume ? drainFirstWorker(db, http, incoming, issued, source, content,
                            secret, coordinator) : issued;
                    executeWorker(bytes.length, yield, resume ? 2 : 1, db, http, incoming, effective,
                            secret, coordinator);
                } finally {
                    server.stop();
                }
            }
        }
    }

    private StageOriginalLateReceiptIntegrationTest.IssuedAttempt drainFirstWorker(DataSource db,
            StageExactOssFixture http, ObjectLocation incoming, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
            StageImportManifest.Source source, BlobObjectId content, String secret, String coordinator) throws Exception {
        Path log = directory.resolve("worker-first-process.log");
        var process = startWorker(directory.resolve("worker-drafts"), log, http.trustRoot(),
                incoming.profile().endpoint(), coordinator, secret, issued, true);
        try {
            assertThat(process.waitFor(45, TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).withFailMessage("First Worker did not positively drain: %s",
                    Files.readString(log)).isZero();
            assertThat(Files.readString(directory.resolve("worker-stopped"))).isEqualTo(STOPPED);
            assertThat(count(db, "stage_import_exact_multipart_part_intents")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isZero();
            assertThat(http.multipartInitiations()).isOne();
            assertThat(http.multipartParts()).isOne();
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertThat(process.waitFor(5, TimeUnit.SECONDS)).isTrue();
            }
        }
        // Actual first process and owned provider/draft have exited. The same real original seal
        // is validated by JdbcStageImportAuthority before the successor obtains custody.
        var first = issued.attempt();
        byte[] drain = CanonicalTaskAdmissionSeals.closedWithoutOwner(issued.seal()).toByteArray();
        first.store().closePredecessor(first.manifest().importId(), first.manifest().sha256(),
                first.request().attempt(), drain, USER, first.owner());
        return StageOriginalLateReceiptIntegrationTest.issueExistingSource(db, first.store(), first.jobs(),
                first.manifest(), first.owner(), source, content, 120_000);
    }

    private void executeWorker(int size, boolean yield, int expectedIssuances, DataSource db, StageExactOssFixture http,
            ObjectLocation incoming, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued, String secret,
            String coordinator) throws Exception {
        var attempt = issued.attempt();
        var gate = yield ? http.pauseManaged(StageExactOssFixture.ResponseKind.PUT) : null;
        Path log = directory.resolve("worker-process.log");
        Path complete = directory.resolve("worker-complete");
        var process = startWorker(directory.resolve("worker-drafts"), log, http.trustRoot(),
                incoming.profile().endpoint(), coordinator, secret, issued, false);
        try {
            if (gate != null) {
                assertThat(gate.awaitEntered(30)).isTrue();
                assertThat(count(db, "stage_import_exact_receipt_issuances")).isOne();
                assertThat(new JdbcExecutionAnchorStore(db).yield(attempt.owner())).isTrue();
                gate.release();
            }
            assertThat(process.waitFor(45, TimeUnit.SECONDS)).isTrue();
            String output = Files.readString(log);
            if (yield) {
                assertThat(process.exitValue()).isNotZero();
                assertThat(complete).doesNotExist();
                assertThat(count(db, "stage_import_exact_publication_acks")).isZero();
                assertThat(count(db, "stage_import_exact_publication_verifications")).isZero();
                assertThat(count(db, "managed_file_exact_publication_selection")).isZero();
                assertThat(http.managedReads()).isZero();
            } else {
                assertThat(process.exitValue()).withFailMessage("Separate Worker did not complete: %s", output)
                        .isZero();
                assertThat(Files.readString(complete)).isEqualTo(SUCCESS);
                assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
                assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();
                assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
                var state = attempt.store().read(attempt.manifest().importId(), attempt.manifest().sha256(),
                        USER, attempt.owner());
                assertThat(state.prepared()).containsExactly(attempt.receipt());
                assertThat(state.verified()).isEmpty();
                assertThat(state.joinedSources()).isEmpty();
                assertThat(state.writeBinding()).isEmpty();
                assertThat(state.published()).isEmpty();
                assertThat(http.largestManagedRangeBytes()).isEqualTo(Math.min(size, READBACK_WINDOW_BYTES));
                if (size > READBACK_WINDOW_BYTES) {
                    assertThat(http.largestSourceRangeBytes()).isEqualTo(PART_BYTES);
                    verifyRetainedSelection(db, http, attempt.receipt().object());
                }
            }
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_receipt_issuances")).isEqualTo(expectedIssuances);
            assertThat(count(db, "stage_import_exact_late_observations")).isZero();
            if (size > StageExactPublication.MAX_SINGLE_OBJECT_BYTES) {
                assertThat(http.writes()).isEqualTo(2);
                assertThat(http.multipartInitiations()).isOne();
                int expectedParts = StageExactMultipartPublication.Plan.of(size).partCount();
                assertThat(http.multipartParts()).isEqualTo(expectedParts);
                assertThat(http.multipartCompletions()).isOne();
                assertThat(count(db, "stage_import_exact_multipart_custody")).isEqualTo(expectedIssuances);
                assertThat(count(db, "stage_import_exact_multipart_part_acks")).isEqualTo(expectedParts);
                assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isOne();
            } else {
                assertThat(http.writes()).isEqualTo(3);
            }
            try (var files = Files.list(directory.resolve("worker-drafts"))) {
                assertThat(files.toList()).isEmpty();
            }
        } finally {
            if (gate != null) gate.release();
            if (process.isAlive()) {
                process.destroyForcibly();
                assertThat(process.waitFor(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    /** Read the retained physical receipt from PostgreSQL and independently reconstruct the original bytes. */
    private static void verifyRetainedSelection(DataSource db, StageExactOssFixture http, BlobObjectId expected)
            throws Exception {
        ExactObjectRevision revision;
        try (var connection = db.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT r.provider, r.scope_sha256, r.object_key, a.version_id, r.content_bytes,
                               s.content_sha256
                        FROM managed_file_exact_publication_selection s
                        JOIN stage_import_exact_publication_reservations r USING (publication_id)
                        JOIN stage_import_exact_publication_acks a USING (publication_id)
                        """)) {
            assertThat(rows.next()).isTrue();
            revision = new ExactObjectRevision(StorageType.valueOf(rows.getString(1)), rows.getString(2),
                    rows.getString(3), rows.getString(4), rows.getLong(5));
            assertThat(rows.getString(6)).isEqualTo(expected.checksum());
            assertThat(revision.sizeBytes()).isEqualTo(expected.size());
            assertThat(rows.next()).isFalse();
        }
        var destination = http.location("managed");
        try (var provider = http.provider()) {
            var accessor = provider.accessor(destination.profile());
            assertThat(accessor.statReservedRevision(destination, revision).immutableVersionId())
                    .isEqualTo(revision.versionId());
            var digest = Sha256Digests.sha256();
            byte[] buffer = new byte[64 * 1024];
            long observed = 0;
            while (observed < revision.sizeBytes()) {
                long length = Math.min(PART_BYTES, revision.sizeBytes() - observed);
                try (var body = accessor.openRevisionRange(destination, revision, observed, length)) {
                    long readback = 0;
                    for (int count; (count = body.read(buffer)) != -1;) {
                        assertThat(count).isPositive();
                        digest.update(buffer, 0, count);
                        readback += count;
                    }
                    assertThat(readback).isEqualTo(length);
                    observed += readback;
                }
            }
            assertThat(observed).isEqualTo(expected.size());
            assertThat(HexFormat.of().formatHex(digest.digest())).isEqualTo(expected.checksum());
        }
    }

    private static Process startWorker(Path drafts, Path log, Path root, String endpoint, String coordinator,
            String secret, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued, boolean stopAfterFirstPart) throws Exception {
        var request = issued.attempt().request();
        var attempt = request.attempt();
        var scope = new StageImportSourceHttp.Scope(USER.attributes().get("tenant_id"), USER.principal(),
                request.importId(), request.manifestSha256(), request.sourceSha256(), attempt.executionId(),
                attempt.taskId(), attempt.workerId(), attempt.workerAdmissionDomain(), attempt.workerIncarnation(),
                attempt.ownerId(), attempt.ownerIncarnation(), attempt.fencingToken(), attempt.controlEpoch(),
                attempt.deadlineEpochMs(), attempt.publicationMode(), attempt.cleanupOnly());
        var task = new StageImportSourceHttp.Request(request.ticket().bearer(), scope, attempt.admissionSha256());
        var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var command = new ArrayList<>(List.of(java));
        if (issued.attempt().receipt().object().size() > READBACK_WINDOW_BYTES) {
            // Independently bound the actual Worker JVM; the local OSS protocol fixture is a different owner.
            command.add("-Xmx128m");
        }
        command.addAll(List.of("-cp", cp, StageExactPublicationTransportIntegrationTest.class.getName()));
        var process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        var mapper = JsonMapperFactory.create();
        try (var input = new DataOutputStream(process.getOutputStream())) {
            // The ephemeral task ticket and test service secret travel only through the owned process pipe.
            input.writeUTF(coordinator);
            input.writeUTF(secret);
            input.writeUTF(endpoint);
            input.writeUTF(root.toString());
            input.writeUTF(drafts.toString());
            input.writeUTF(mapper.writeValueAsString(task));
            input.writeUTF(mapper.writeValueAsString(issued.attempt().manifest().copyScope(request.sourceSha256())));
            input.writeUTF(Base64.getEncoder().encodeToString(issued.grant().toByteArray()));
            input.writeBoolean(stopAfterFirstPart);
        } catch (Exception failure) {
            process.destroyForcibly();
            throw failure;
        }
        return process;
    }

    /** Entry point for the separate local Worker test JVM; no PostgreSQL access or in-memory authority. */
    public static void main(String[] args) throws Exception {
        // The independent JVM must not inherit uncontrolled SDK wire tracing from its launcher.
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).setLevel(Level.WARN);
        ((Logger) LoggerFactory.getLogger("org.apache.hc.client5.http")).setLevel(Level.WARN);
        var mapper = JsonMapperFactory.create();
        try (var input = new DataInputStream(System.in)) {
            String coordinator = input.readUTF();
            String secret = input.readUTF();
            String endpoint = input.readUTF();
            Path root = Path.of(input.readUTF());
            Path drafts = Path.of(input.readUTF());
            var task = mapper.readValue(input.readUTF(), StageImportSourceHttp.Request.class);
            var scope = mapper.readValue(input.readUTF(), StageImportManifest.CopyScope.class);
            var grant = StageResourceGrant.parseFrom(Base64.getDecoder().decode(input.readUTF()));
            boolean stopAfterFirstPart = input.readBoolean();
            var incoming = location(endpoint, "incoming");
            var destination = location(endpoint, "managed");
            var budget = new CopyPreparation(grant, task.scope().deadlineEpochMs(), Clock.systemUTC());
            var sourceProvider = provider(root);
            budget.ownSourceClient(sourceProvider);
            try (var destinationProvider = provider(root)) {
                var client = CopySourceReadClient.forLoopbackTest(coordinator, secret);
                var owner = new RemoteStageExactSinglePublication(client, task, destination);
                var multipart = new PagedMultipart(new RemoteStageExactMultipartPublication(client, task),
                        stopAfterFirstPart);
                var publisher = new StageExactSourcePublisher(drafts, Math.max(1, scope.source().sizeBytes()),
                        Duration.ofMinutes(2), Set.of("application/octet-stream"));
                var source = new StageExactSourcePublisher.Source(
                        () -> sourceProvider.accessor(incoming.profile()), incoming, scope, null,
                        "application/octet-stream");
                var target = new StageExactSourcePublisher.Destination(
                        () -> destinationProvider.accessor(destination.profile()), destination, owner, multipart);
                try {
                    var selected = publisher.publish(source, target, budget);
                    assertThat(selected.object().size()).isEqualTo(scope.source().sizeBytes());
                    assertThat(selected.revision().scopeSha256()).isEqualTo(destination.revisionScopeSha256());
                    assertThat(budget.usage().getObjectStoreReadBytes()).isEqualTo(2L * scope.source().sizeBytes());
                    assertThat(budget.usage().getObjectStoreWriteBytes())
                            .isEqualTo(scope.source().sizeBytes() - multipart.priorBytes);
                    assertThat(budget.usage().getSpillBytes()).isEqualTo(scope.source().sizeBytes());
                    if (scope.source().sizeBytes() > StageExactPublication.MAX_SINGLE_OBJECT_BYTES) {
                        assertThat(multipart.pages).isEqualTo(StageExactMultipartPublication.Plan.of(
                                scope.source().sizeBytes()).partCount());
                    }
                    if (stopAfterFirstPart) throw new AssertionError("Fixture did not stop before second issue");
                } catch (StopAfterJoinedPart stopped) {
                    if (!stopAfterFirstPart) throw stopped;
                    assertThat(multipart.priorBytes).isZero();
                    assertThat(multipart.pages).isZero();
                }
            } finally {
                assertThat(budget.cleanupSourceClient()).isTrue();
            }
            assertThat(budget.resourcesReleased()).isTrue();
            Files.writeString(drafts.resolveSibling(stopAfterFirstPart ? "worker-stopped" : "worker-complete"),
                    stopAfterFirstPart ? STOPPED : SUCCESS);
        }
    }

    private static ObjectLocation location(String endpoint, String prefix) {
        return new ObjectLocation(new StorageProfile(prefix, StorageType.OSS, "test-bucket", prefix,
                endpoint, "cn-hangzhou", Map.of(), Map.of("path-style-access", "true", "sse-type", "AES256")),
                prefix);
    }

    private static OssObjectStoreAccessorProvider provider(Path root) throws Exception {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                TestHttpsEndpoint.trustContext(root));
    }

    private static long count(DataSource source, String table) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT count(*) FROM " + table)) {
            if (!rows.next()) throw new AssertionError("missing count");
            return rows.getLong(1);
        }
    }

    private static final class StopAfterJoinedPart extends RuntimeException {}

    /** Actual remote authority; the fixture requests one receipt per page to exercise real cursor traversal. */
    private static final class PagedMultipart implements StageExactMultipartPublication.Authority {
        private final StageExactMultipartPublication.Authority remote;
        private final boolean stopAfterFirstPart;
        private long priorBytes;
        private int pages;

        PagedMultipart(StageExactMultipartPublication.Authority remote, boolean stopAfterFirstPart) {
            this.remote = remote;
            this.stopAfterFirstPart = stopAfterFirstPart;
        }

        @Override public StageExactMultipartPublication.OpenProposal proposeOpen(StageImportManifest.CopyReceipt receipt,
                UUID freshId) {
            var proposal = remote.proposeOpen(receipt, freshId);
            var state = proposal.state();
            priorBytes = Math.min(state.plan().sizeBytes(), state.acknowledgedPartCount() * state.plan().partBytes());
            return proposal;
        }
        @Override public StageExactMultipartPublication.State admitOpen(StageExactMultipartPublication.OpenProposal proposal) {
            return remote.admitOpen(proposal);
        }
        @Override public void acknowledgeUpload(StageExactMultipartPublication.OriginalUpload original) {
            remote.acknowledgeUpload(original);
        }
        @Override public void issuePart(StageExactPublication.Reservation reservation, StageExactMultipartPublication.Part part) {
            // Ordinary ownership stop after the genuine first original ACK returned, before entering any second issue.
            if (stopAfterFirstPart && part.number() == 2) throw new StopAfterJoinedPart();
            remote.issuePart(reservation, part);
        }
        @Override public void acknowledgePart(StageExactMultipartPublication.OriginalPart original) {
            remote.acknowledgePart(original);
        }
        @Override public void freezeCompletion(StageExactPublication.Reservation reservation) {
            remote.freezeCompletion(reservation);
        }
        @Override public StageExactMultipartPublication.PartPage completionParts(StageExactPublication.Reservation reservation,
                int afterPart, int maxItems) {
            var page = remote.completionParts(reservation, afterPart, 1);
            pages++;
            return page;
        }
        @Override public void acknowledgeCompletion(StageExactMultipartPublication.OriginalCompletion original) {
            remote.acknowledgeCompletion(original);
        }
        @Override public StageExactPublication.Selection select(StageExactPublication.VerifiedReadback verification) {
            return remote.select(verification);
        }
    }
}
