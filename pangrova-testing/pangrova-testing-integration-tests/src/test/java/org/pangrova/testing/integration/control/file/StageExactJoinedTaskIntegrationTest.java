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
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.coordinator.file.importing.StageDisplacedObjectRetirement;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.oss.blob.OssBlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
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
import org.pangrova.worker.copy.SourceObjectAccess;
import org.pangrova.worker.copy.StagePreparationHost;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @Test
    void joinedOpaqueReferenceStreamsOriginalHistoricalBytesAfterOrdinaryCurrentReplacement() throws Exception {
        byte[] bytes = new byte[PART_BYTES + 137];
        Arrays.fill(bytes, 0, PART_BYTES, (byte) 31);
        Arrays.fill(bytes, PART_BYTES, bytes.length, (byte) 47);
        run(bytes, 1, false, false, true);
    }

    @Test
    void joinedSmallReferenceStreamsOriginalHistoricalBytesAfterOrdinaryCurrentReplacement() throws Exception {
        run(new byte[]{19, 21, 36}, 1, false, false, true);
    }

    @Test
    void joinedCanonicalEmptyReferenceHasExactMetadataAndNoPayloadRead() throws Exception {
        run(new byte[0], 1, false, false, true);
    }

    private void run(byte[] bytes, int jobs, boolean cancelFirst, boolean upgradePending) throws Exception {
        run(bytes, jobs, cancelFirst, upgradePending, false);
    }

    private void run(byte[] bytes, int jobs, boolean cancelFirst, boolean upgradePending,
            boolean qualifyReader) throws Exception {
        DataSource actual = importDatabase(bytes.length, qualifyReader, upgradePending);
        var observed = qualifyReader ? new SelectedReceiptQueries(actual) : null;
        DataSource db = observed == null ? actual : observed.dataSource();
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider()) {
            var incoming = http.location("incoming");
            var destination = exactDestination(http.location("incoming").profile().endpoint());
            var accessor = uploader.accessor(incoming.profile());
            String name = "media/source-file.bin";
            var revision = accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(bytes),
                    bytes.length, null);
            accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(new byte[bytes.length]),
                    bytes.length, null);
            var source = new StageImportManifest.Source(name, revision.versionId(),
                    accessor.statRevision(incoming, revision).etag(), bytes.length);
            var content = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes),
                    bytes.length);
            UUID priorWinner = null;
            StageOriginalLateReceiptIntegrationTest.Attempt latest = null;
            for (int index = 0; index < jobs; index++) {
                StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued;
                if (qualifyReader && bytes.length > 0) {
                    issued = prepareOtherSource(db, http, incoming, destination, source, content, accessor);
                } else if (upgradePending && index == 0) {
                    var opened = StageOriginalLateReceiptIntegrationTest.openManifest(db, destination,
                            incoming.profile().name(), List.of(source));
                    issued = StageOriginalLateReceiptIntegrationTest.issuePredecessorSource(db, opened, source, content);
                } else {
                    issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                            incoming.profile().name(), source, content, 120_000, false);
                }
                if (cancelFirst) {
                    assertCancelled(db, http, incoming, issued);
                    // Reopen the same immutable source after the real unsuccessful Worker has joined.
                    var old = issued.attempt();
                    issued = StageOriginalLateReceiptIntegrationTest.issueExistingSource(db, old.store(), old.jobs(),
                            old.manifest(), old.owner(), source, content, 120_000, false);
                }
                latest = issued.attempt();
                UUID winner = runIssued(directory, db, http, incoming, issued, content, priorWinner,
                        upgradePending && index == 0, qualifyReader, observed);
                if (priorWinner != null) assertThat(winner).isEqualTo(priorWinner);
                priorWinner = winner;
            }
            assertThat(http.writes()).isEqualTo(expectedWrites(bytes.length, jobs, qualifyReader));
            assertThat(http.multipartCompletions()).isEqualTo(bytes.length > PART_BYTES ? jobs : 0);
            if (jobs == 2 && bytes.length < PART_BYTES && !qualifyReader) {
                try (var connection = db.getConnection()) {
                    var bound = java.util.Objects.requireNonNull(latest);
                    var managed = uploader.accessor(destination.profile());
                    var retirement = new StageDisplacedObjectRetirement(bound.store(),
                            installed -> assertThat(installed).isEqualTo(destination));
                    StageDisplacedEvidenceAssertions.verifyProviderRetirement(connection, managed, destination,
                            priorWinner, candidate -> retirement.reclaim(bound.manifest(), candidate, USER,
                                    bound.owner(), destination, managed).orElseThrow());
                }
            }
        }
    }

    private static DataSource importDatabase(int sourceBytes, boolean qualifyReader, boolean upgradePending)
            throws Exception {
        boolean upgradeExactIntent = qualifyReader && sourceBytes > 0;
        if (!upgradePending && !upgradeExactIntent) return MigratedPostgres.create();
        DataSource actual = SharedPostgres.isolatedDataSource();
        String version = upgradePending ? "213" : "215";
        var predecessor = Flyway.configure().dataSource(actual).locations("classpath:db/migration")
                .target(version).load();
        predecessor.migrate();
        assertThat(predecessor.info().current().getVersion().getVersion()).isEqualTo(version);
        return actual;
    }

    private static int expectedWrites(int sourceBytes, int jobs, boolean qualifyReader) {
        return (sourceBytes > PART_BYTES ? 2 : 2 + jobs)
                + (qualifyReader ? jobs : 0) + (qualifyReader && sourceBytes > 0 ? 2 * jobs : 0);
    }

    private StageOriginalLateReceiptIntegrationTest.IssuedAttempt prepareOtherSource(DataSource db,
            StageExactOssFixture http, ObjectLocation incoming, ObjectLocation destination,
            StageImportManifest.Source selected, BlobObjectId selectedContent,
            org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor) throws Exception {
        byte[] bytes = {87, 12, 34};
        int requests = http.requestCount();
        assertThatThrownBy(() -> accessor.putReservedRevision(incoming, "media/auxiliary file.bin",
                new ByteArrayInputStream(bytes), bytes.length, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonical object key");
        assertThat(http.requestCount()).isEqualTo(requests);
        String path = "media/auxiliary-file.bin";
        var original = accessor.putReservedRevision(incoming, path, new ByteArrayInputStream(bytes), bytes.length, null);
        var auxiliary = new StageImportManifest.Source(path, original.versionId(),
                accessor.statRevision(incoming, original).etag(), bytes.length);
        var content = new BlobObjectId(selectedContent.tenantScope(), Sha256Digests.sha256Hex(bytes), bytes.length);
        var opened = StageOriginalLateReceiptIntegrationTest.openManifest(db, destination,
                incoming.profile().name(), List.of(selected, auxiliary));
        var issued = StageOriginalLateReceiptIntegrationTest.issuePredecessorSource(db, opened, auxiliary, content);
        runIssued(directory, db, http, incoming, issued, content, null, false, false, null);
        return StageOriginalLateReceiptIntegrationTest.issuePredecessorSource(db, opened, selected, selectedContent);
    }

    private void assertCancelled(DataSource db, StageExactOssFixture http, ObjectLocation incoming,
            StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued) throws Exception {
        int providerRequests = http.requestCount();
        var request = request(issued);
        // The actual in-process admission is sealed and drained before I/O, so no source ticket
        // need be redeemed; the result is the original canonical joined cancellation.
        var result = worker(directory, http, incoming, request, "http://127.0.0.1:1", UUID.randomUUID().toString(),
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

    static UUID runActualJoinedSource(java.nio.file.Path directory, DataSource db, StageExactOssFixture http,
            ObjectLocation incoming, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
            BlobObjectId content, UUID priorWinner) throws Exception {
        return runIssued(directory, db, http, incoming, issued, content, priorWinner, false, false, null);
    }

    private static UUID runIssued(java.nio.file.Path directory, DataSource db, StageExactOssFixture http,
            ObjectLocation incoming,
            StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
            BlobObjectId content, UUID priorWinner, boolean upgradePending, boolean qualifyReader,
            SelectedReceiptQueries observed) throws Exception {
        long bytes = content.size();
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
                var result = worker(directory, http, incoming, request, coordinator, secret, Action.PUBLISH, null);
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
                if (qualifyReader) {
                    var attempt = issued.attempt();
                    int before = http.requestCount();
                    assertThatThrownBy(() -> attempt.store().requireJoinedExactFile(
                            attempt.request(), USER, attempt.owner())).isInstanceOf(AccessDeniedException.class);
                    assertThatThrownBy(() -> attempt.store().requireJoinedExactFiles(attempt.manifest().importId(),
                            attempt.manifest().sha256(), USER, attempt.owner())).isInstanceOf(AccessDeniedException.class);
                    assertThat(http.requestCount()).isEqualTo(before);
                }
                UUID winner = requireJoined(db, issued, request, result, content, priorWinner);
                assertThat(result.getUsage().getObjectStoreReadBytes()).isEqualTo(2L * bytes);
                assertThat(result.getUsage().getObjectStoreWriteBytes()).isEqualTo(bytes);
                assertThat(result.getUsage().getSpillBytes()).isEqualTo(bytes);
                int requests = http.requestCount();
                var replay = worker(directory, http, incoming, request, coordinator, secret, Action.REPLAY, result);
                assertThat(replay).isEqualTo(result);
                assertThat(requireJoined(db, issued, request, replay, content, priorWinner)).isEqualTo(winner);
                assertThat(http.requestCount()).isEqualTo(requests);
                if (qualifyReader) {
                    verifyManagedRead(db, http, issued, content, observed,
                            directory.resolve("joined-file-rows-" + UUID.randomUUID()));
                }
                return winner;
            } finally {
                server.stop();
            }
        }
    }

    private static void verifyManagedRead(DataSource db, StageExactOssFixture http,
            StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued, BlobObjectId content,
            SelectedReceiptQueries observed, java.nio.file.Path sdkPath) throws Exception {
        var attempt = issued.attempt();
        assertThat(attempt.store().read(attempt.manifest().importId(), attempt.manifest().sha256(),
                USER, attempt.owner()).prepared()).hasSize(content.size() > 0 ? 2 : 1);
        var destination = exactDestination(http.location("incoming").profile().endpoint());
        if (content.size() > 0) {
            // Original successful joined rows existed under the actual preceding V215 before freeze.
            var freeze = Flyway.configure().dataSource(db).locations("classpath:db/migration")
                    .target("216").load();
            assertThat(freeze.migrate().migrationsExecuted).isOne();
            freeze.validate();
            assertThat(freeze.migrate().migrationsExecuted).isZero();
            var current = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
            current.migrate();
            current.validate();
            assertThat(current.migrate().migrationsExecuted).isZero();
        }
        var generations = StageExactIntentFixture.generations(sdkPath.resolveSibling("keys-" + UUID.randomUUID()));
        try (var provider = http.provider(); var keys = generations.first()) {
            var target = attempt.jobs().owned(attempt.manifest().importId(), attempt.owner()).submission().destination();
            var plan = verifyExactRows(attempt, keys, target.target(), http, sdkPath);
            var intent = StageExactIntentFixture.freeze(db, destination, attempt, keys, target, plan);
            observed.begin(attempt.request().sourceSha256());
            var selected = attempt.store().requireJoinedExactFile(attempt.request(), USER, attempt.owner());
            assertThat(selected.object()).isEqualTo(content);
            var accessor = provider.accessor(destination.profile());
            var reference = keys.exactReference(selected);
            var decoded = ExactManagedFileReference.parse(reference.uri(), reference.mimeType(),
                    content.size(), content.checksum());
            assertThat(decoded).isEqualTo(reference);
            String path = destination.requireRevisionPath(selected.revision().provider(), selected.revision());
            // Ordinary isolated current-object replacement, not a modification of the immutable selected version.
            var replacement = accessor.putReservedRevision(destination, path,
                    new ByteArrayInputStream(new byte[Math.toIntExact(content.size())]),
                    content.size(), MIME);
            assertThat(replacement.versionId()).isNotEqualTo(selected.revision().versionId());
            var reads = StageExactManagedReaderProbe.verify(decoded, keys,
                    () -> attempt.store().requireJoinedExactFile(attempt.request(), USER, attempt.owner()),
                    destination, accessor, http);
            int observedQueries = 1 + reads.reauthorizations();
            assertThat(observed.queries()).isEqualTo(observedQueries);
            int requests = http.requestCount();
            var anchors = new JdbcExecutionAnchorStore(db);
            assertThat(anchors.yield(attempt.owner())).isTrue();
            reads.verifyOwnerLost();
            assertThat(observed.queries()).isEqualTo(observedQueries);
            observed.end();
            keys.close();
            var recovered = anchors.tryAcquire(attempt.owner().executionId(), "recovered-owner",
                    UUID.randomUUID().toString(), Duration.ofMinutes(2)).orElseThrow();
            assertThat(recovered.fencingToken()).isGreaterThan(attempt.owner().fencingToken());
            try (var incomplete = generations.withoutOriginal()) {
                var unavailable = StageOriginalLateReceiptIntegrationTest.exactIntentStore(db, destination, incomplete);
                assertThatThrownBy(() -> unavailable.requireFrozenExactIntent(attempt.manifest().importId(),
                        attempt.manifest().sha256(), USER, recovered)).isInstanceOf(IllegalArgumentException.class);
            }
            try (var rotated = generations.second()) {
                var recoveredStore = StageOriginalLateReceiptIntegrationTest.exactIntentStore(db, destination, rotated);
                var recoveredIntent = recoveredStore.requireFrozenExactIntent(attempt.manifest().importId(),
                        attempt.manifest().sha256(), USER, recovered);
                assertThat(recoveredIntent).isEqualTo(intent);
                var recoveredCopies = recoveredStore.requireJoinedExactFiles(attempt.manifest().importId(),
                        attempt.manifest().sha256(), USER, recovered);
                var recoveredPlan = StageImportRows.replayExactPlan(attempt.manifest(), recoveredCopies,
                        recoveredIntent.rows(), rotated, target.target());
                assertThat(recoveredPlan).isEqualTo(plan);
                assertThat(rotated.activeGeneration()).isNotEqualTo(intent.rows().keyGeneration());
                assertThat(StageImportRows.exactPlan(attempt.manifest(), recoveredCopies, rotated, target.target()))
                        .isNotEqualTo(plan);
                assertThat(recoveredStore.freezeExactIntent(attempt.manifest().importId(), attempt.manifest().sha256(),
                        intent, USER, recovered)).isEqualTo(intent);
                StageExactIntentFixture.assertNoChild(db, attempt.manifest().importId(), intent);
            }
            assertThat(http.requestCount()).isEqualTo(requests);
            assertThat(anchors.yield(recovered)).isTrue();
        }
    }

    private static StageImportRows.Plan verifyExactRows(StageOriginalLateReceiptIntegrationTest.Attempt attempt,
            ManagedFileCapabilityKeyring keys, StageImportRows.Target target,
            StageExactOssFixture http, java.nio.file.Path sdkPath) throws Exception {
        int before = http.requestCount();
        var manifest = attempt.manifest();
        var copies = attempt.store().requireJoinedExactFiles(manifest.importId(), manifest.sha256(), USER,
                attempt.owner());
        assertThat(copies).hasSize(manifest.sources().size());
        var plan = StageImportRows.exactPlan(manifest, copies, keys, target);
        assertThat(plan.expectedRows()).isEqualTo(manifest.sources().size());
        assertThat(plan.rows()).extracting(StageImportRows.FileRow::sourceSha256)
                .containsExactlyElementsOf(manifest.sources().stream().map(StageImportManifest.Source::sha256).toList());
        for (int index = 0; index < plan.rows().size(); index++) {
            var copy = copies.get(index);
            var row = plan.rows().get(index);
            var decoded = ExactManagedFileReference.parse(row.uri(), row.mimeType(), row.sizeBytes(), row.checksum());
            keys.requireExactReference(decoded, copy.revision());
        }
        var state = attempt.store().read(manifest.importId(), manifest.sha256(), USER, attempt.owner());
        assertThat(state.verified()).isEmpty();
        assertThat(state.joinedSources()).isEmpty();
        assertThat(state.writeBinding()).isEmpty();
        assertThat(state.published()).isEmpty();
        LanceExactManagedRowOracle.verify(sdkPath, plan.rows());
        assertThat(http.requestCount()).isEqualTo(before);
        return plan;
    }

    static PrepareStageImportRequest request(StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued) {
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

    static UUID requireJoined(DataSource db, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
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
        assertThat(state.prepared()).filteredOn(value -> value.sourceSha256().equals(attempt.request().sourceSha256()))
                .containsExactly(attempt.receipt());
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
                    if (content.size() < PART_BYTES) {
                        var found = attempt.store().inspectDisplacedVersion(attempt.manifest().importId(),
                                attempt.manifest().sha256(), candidate, USER, attempt.owner()).orElseThrow();
                        assertThat(found.candidate()).isEqualTo(candidate);
                        assertThat(found.retainedWinner()).isEqualTo(winner);
                        assertThat(found.revision().objectKey()).isNotEqualTo(selected.revision().objectKey());
                        assertThat(found.contentSha256()).isEqualTo(content.checksum());
                        assertThat(attempt.store().inspectDisplacedVersion(attempt.manifest().importId(),
                                attempt.manifest().sha256(), winner, USER, attempt.owner())).isEmpty();
                        var owner = attempt.owner();
                        var predecessor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                                owner.executionId(), owner.ownerId(), owner.ownerIncarnation() + "-old",
                                owner.fencingToken(), owner.acquiredAt(), owner.expiresAt());
                        assertThatThrownBy(() -> attempt.store().inspectDisplacedVersion(
                                attempt.manifest().importId(), attempt.manifest().sha256(), candidate,
                                USER, predecessor)).isInstanceOf(ExecutionOwnerLostException.class);
                    }
                }
                assertThat(rows.next()).isFalse();
                return winner;
            }
        }
    }

    private static SourcePreparationResult worker(java.nio.file.Path directory, StageExactOssFixture http,
            ObjectLocation incoming,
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
            Function<StorageType, ObjectStoreAccessorProvider> providers = type -> {
                if (type != StorageType.OSS) throw new IllegalArgumentException("Fixture provider");
                return provider(trust);
            };
            try (var leases = StagePreparationHost.openExact(exactFile(endpoint, staging, 2L * PART_BYTES),
                    client, exactFactories(), SourceObjectAccess.forLoopbackTest(providers), providers)) {
                assertThat(leases.supportsNativeInputs()).isFalse();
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

    static List<BlobStorageFactory> exactFactories() {
        return List.of(new OssBlobStorageFactory());
    }

    private static Map<String, String> exactRoute(String endpoint) {
        return Map.of("file.storage-backend", "oss", "file.storage.oss.bucket", "test-bucket",
                "file.storage.oss.region", "cn-hangzhou", "file.storage.oss.endpoint", endpoint,
                "file.storage.oss.prefix", "managed", "file.storage.oss.sse", "AES256",
                "file.storage.oss.path-style-access", "true");
    }

    static ObjectLocation exactDestination(String endpoint) {
        return BlobStorageFactory.requireExactManagedLocation(exactRoute(endpoint), exactFactories());
    }

    static FileStorageConfig exactFile(String endpoint, java.nio.file.Path staging, long maxBytes) {
        var properties = new java.util.HashMap<>(exactRoute(endpoint));
        properties.put("file.storage-staging-root", staging.toString());
        properties.put("file.stage-import.max-bytes", Long.toString(maxBytes));
        properties.put("file.stage-import.allowed-mime-types", MIME);
        return new FileStorageConfig(properties);
    }

    private static OssObjectStoreAccessorProvider provider(java.nio.file.Path root) {
        try {
            return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                    TestHttpsEndpoint.trustContext(root));
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot create isolated SDK provider", failure);
        }
    }

    /** Observes actual PostgreSQL receipt queries and their returned row counts without changing the SQL. */
    private static final class SelectedReceiptQueries {
        private final DataSource actual;
        private final AtomicReference<String> source = new AtomicReference<>();
        private final AtomicInteger queries = new AtomicInteger();

        SelectedReceiptQueries(DataSource actual) { this.actual = actual; }

        void begin(String selectedSource) {
            source.set(selectedSource);
            queries.set(0);
        }

        int queries() { return queries.get(); }

        void end() { source.set(null); }

        DataSource dataSource() {
            return (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{DataSource.class}, (proxy, method, args) -> {
                        Object result = invoke(actual, method, args);
                        return result instanceof Connection connection ? connection(connection) : result;
                    });
        }

        private Connection connection(Connection actualConnection) {
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                        Object result = invoke(actualConnection, method, args);
                        if (source.get() != null && method.getName().equals("prepareStatement")
                                && args[0] instanceof String sql) {
                            boolean receipt = sql.startsWith("SELECT r.source_sha256");
                            boolean admission = sql.startsWith("SELECT a.attempt_json->>'publicationMode'");
                            if (receipt || admission) {
                                assertThat(sql).contains(receipt ? "r.source_sha256=ANY(?)" : "a.source_sha256=ANY(?)");
                                return selected((PreparedStatement) result, receipt);
                            }
                        }
                        return result;
                    });
        }

        private PreparedStatement selected(PreparedStatement actualStatement, boolean receipt) {
            var bound = new AtomicBoolean();
            return (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
                        if (method.getName().equals("setArray")) {
                            var values = (java.sql.Array) args[1];
                            assertThat((Object[]) values.getArray()).containsExactly(source.get());
                            bound.set(true);
                        }
                        Object result = invoke(actualStatement, method, args);
                        if (method.getName().equals("executeQuery")) {
                            assertThat(bound).isTrue();
                            if (receipt) queries.incrementAndGet();
                            return rows((ResultSet) result);
                        }
                        return result;
                    });
        }

        private ResultSet rows(ResultSet actualRows) {
            var count = new AtomicInteger();
            return (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{ResultSet.class}, (proxy, method, args) -> {
                        Object result = invoke(actualRows, method, args);
                        if (method.getName().equals("next") && Boolean.TRUE.equals(result)) {
                            assertThat(count.incrementAndGet()).isOne();
                        }
                        return result;
                    });
        }

        private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }
    }

    /**
     * Test-only current source projection for the official OSS TLS oracle. Actual production public Stage
     * eligibility stays S3; this fixture uses the existing exact durable nonce/current authority and no new route.
     */
    @Path("/v1/internal/stage-import-source")
    public static final class SourceProjection {
        private final java.util.function.Supplier<StageOriginalLateReceiptIntegrationTest.Attempt> attempt;
        private final java.util.function.Supplier<StageImportSourceHttp.Request> wire;
        private final ObjectLocation incoming;

        SourceProjection(StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
                StageImportSourceHttp.Request wire, ObjectLocation incoming) {
            this(issued::attempt, () -> wire, incoming);
        }

        SourceProjection(java.util.function.Supplier<StageOriginalLateReceiptIntegrationTest.Attempt> attempt,
                java.util.function.Supplier<StageImportSourceHttp.Request> wire, ObjectLocation incoming) {
            this.attempt = attempt;
            this.wire = wire;
            this.incoming = incoming;
        }

        @POST
        @Path("/redeem")
        public StageImportSourceHttp.Redemption redeem(StageImportSourceHttp.Request request,
                @Context ContainerRequestContext context) {
            requireCurrent(request, context);
            var actual = java.util.Objects.requireNonNull(attempt.get());
            actual.store().redeem(actual.request(), USER, actual.owner());
            return current(request, context);
        }

        @POST
        @Path("/current")
        public StageImportSourceHttp.Redemption current(StageImportSourceHttp.Request request,
                @Context ContainerRequestContext context) {
            requireCurrent(request, context);
            var actual = java.util.Objects.requireNonNull(attempt.get());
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
            if (!request.equals(wire.get())) throw new AccessDeniedException("Different original fixture task");
        }
    }
}
