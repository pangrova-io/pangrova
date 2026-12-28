package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CurrentSourceActorObservation;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadSourceSqlSessionRequest;
import org.pangrova.protocol.meta.v1.ReadSourceSqlSessionResponse;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceSqlProperty;
import org.pangrova.protocol.meta.v1.SourceSqlSessionActiveHead;
import org.pangrova.protocol.meta.v1.SourceSqlSessionObservation;
import org.pangrova.protocol.meta.v1.SourceSqlSessionOutcome;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejected;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejection;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end mTLS MetaClient -> SourceIssuerAuthorityClient -> MetaSqlSessionStore tests (zero PG). */
final class MetaSqlSessionStoreTest {
    private static final byte[] CLUSTER = new byte[]{1, 2};
    private static final byte[] GROUP = new byte[]{3, 4};
    private static final ReadRoute ROUTE = ReadRoute.newBuilder()
            .setClusterIncarnation(ByteString.copyFrom(CLUSTER)).setGroupId(ByteString.copyFrom(GROUP))
            .setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1"))
            .setOwnerEpoch(1).setDirectoryRevision(1).setAuthorityEpoch(1).build();
    private static final SqlSessionState.Owner OWNER = new SqlSessionState.Owner("tenant-a", "alice");

    @TempDir Path temporary;

    @Test
    void fullSqlSessionLifecycleReplayConflictsAndClosureOverPinnedMtls() throws Exception {
        try (var fixture = new Fixture()) {
            String opId = UUID.randomUUID().toString();
            var ddlOwner = new SourceCatalogIntentCodec.DdlOwner(
                    new ExecutionAnchor(opId, "coord-1", "inc-1", 7L,
                            Instant.now().minusSeconds(1), Instant.now().plusSeconds(60)),
                    "33".repeat(32), 1L);
            var store = new MetaSqlSessionStore(
                    SelectedMetaScope.bind(fixture.client, ROUTE).sourceIssuerAuthority(),
                    id -> opId.equals(id) ? Optional.of(ddlOwner) : Optional.empty());

            // 1. Open + exact idempotent replay returns original server-issued session ID
            String keyDigest = Sha256Digests.sha256Hex("open-key-1");
            var openReq = new SqlSessionState.Open(keyDigest, Map.of("catalog", "lake", "schema", "sales"), 60_000L);
            SqlSessionState opened = store.openOrReplay(OWNER, openReq);
            assertEquals(0L, opened.selection().revision());
            assertEquals(Map.of("catalog", "lake", "schema", "sales"), opened.properties());

            SqlSessionState replayed = store.openOrReplay(OWNER, openReq);
            assertEquals(opened.selection(), replayed.selection());
            assertEquals(opened.expiresAt(), replayed.expiresAt());

            // 2. Changed properties under same open key -> OPEN_CONFLICT
            var conflictingOpen = new SqlSessionState.Open(keyDigest, Map.of("catalog", "other"), 60_000L);
            SqlSessionException openConflict = assertThrows(SqlSessionException.class,
                    () -> store.openOrReplay(OWNER, conflictingOpen));
            assertEquals(SqlSessionFailureReason.OPEN_CONFLICT, openConflict.reason());

            // 3. Active head + current exact revision check
            SqlSessionState head0 = store.activeHead(OWNER, opened.selection().sessionId());
            assertEquals(opened, head0);
            assertEquals(opened, store.current(OWNER, opened.selection()));

            // 4. SET property -> revision 1, stale expected revision -> REVISION_CONFLICT
            SqlSessionState rev1 = store.set(OWNER, new SqlSessionState.Mutation(
                    opId, opened.selection(), "schema", "analytics"));
            assertEquals(1L, rev1.selection().revision());
            assertEquals(Map.of("catalog", "lake", "schema", "analytics"), rev1.properties());

            // 4b. Exact assignment replay does not depend on a live execution owner
            var replayWithoutOwner = new MetaSqlSessionStore(
                    SelectedMetaScope.bind(fixture.client, ROUTE).sourceIssuerAuthority(), id -> Optional.empty());
            SqlSessionState replayedSet = replayWithoutOwner.set(OWNER, new SqlSessionState.Mutation(
                    opId, opened.selection(), "schema", "analytics"));
            assertEquals(rev1, replayedSet);
            SqlSessionException noOwner = assertThrows(SqlSessionException.class,
                    () -> replayWithoutOwner.set(OWNER, new SqlSessionState.Mutation(
                            UUID.randomUUID().toString(), rev1.selection(), "schema", "other")));
            assertEquals(SqlSessionFailureReason.UNAVAILABLE, noOwner.reason());

            SqlSessionException stale = assertThrows(SqlSessionException.class,
                    () -> store.current(OWNER, opened.selection()));
            assertEquals(SqlSessionFailureReason.REVISION_CONFLICT, stale.reason());

            // 5. Retained assignment receipt lookup survives after closure
            Optional<SqlSessionState> receipt = store.mutationReceipt(OWNER,
                    new SqlSessionState.ReceiptKey(opened.selection().sessionId(), opId));
            assertTrue(receipt.isPresent());
            assertEquals(1L, receipt.orElseThrow().selection().revision());
            assertEquals("analytics", receipt.orElseThrow().properties().get("schema"));

            // 6. Absent assignment receipt returns empty
            assertTrue(store.mutationReceipt(OWNER,
                    new SqlSessionState.ReceiptKey(opened.selection().sessionId(), UUID.randomUUID().toString()))
                    .isEmpty());

            // 7. Monotonic close -> activeHead fails closed, historical receipt remains readable
            store.close(OWNER, opened.selection().sessionId());
            SqlSessionException closedErr = assertThrows(SqlSessionException.class,
                    () -> store.activeHead(OWNER, opened.selection().sessionId()));
            assertEquals(SqlSessionFailureReason.UNAVAILABLE, closedErr.reason());
            assertTrue(store.mutationReceipt(OWNER,
                    new SqlSessionState.ReceiptKey(opened.selection().sessionId(), opId)).isPresent());

            // 8. Expired receipt surfaces exact RECEIPT_EXPIRED
            fixture.service.forceExpiredReceipt = true;
            SqlSessionException expired = assertThrows(SqlSessionException.class,
                    () -> store.mutationReceipt(OWNER,
                            new SqlSessionState.ReceiptKey(opened.selection().sessionId(), opId)));
            assertEquals(SqlSessionFailureReason.RECEIPT_EXPIRED, expired.reason());
        }
    }

    @Test
    void onlyActiveRosterSaturationIsQuotaAndAnOriginalReceiptWinsAtEitherLimit() throws Exception {
        try (var fixture = new Fixture()) {
            String opId = UUID.randomUUID().toString();
            var ddlOwner = new SourceCatalogIntentCodec.DdlOwner(
                    new ExecutionAnchor(opId, "coord-1", "inc-1", 7L,
                            Instant.now().minusSeconds(1), Instant.now().plusSeconds(60)),
                    "33".repeat(32), 1L);
            var store = new MetaSqlSessionStore(
                    SelectedMetaScope.bind(fixture.client, ROUTE).sourceIssuerAuthority(),
                    id -> opId.equals(id) ? Optional.of(ddlOwner) : Optional.empty());
            var key = new SqlSessionState.Open(Sha256Digests.sha256Hex("capacity"), Map.of(), 60_000L);
            fixture.service.actorAdmissionFull = true;
            assertThrows(QueryRejectedException.class, () -> store.openOrReplay(OWNER, key));
            fixture.service.actorAdmissionFull = false;
            fixture.service.rejection = SourceAuthorityUnavailable.Reason.SQL_SESSION_ACTIVE_QUOTA;
            var quota = assertThrows(SqlSessionException.class, () -> store.openOrReplay(OWNER, key));
            assertEquals(SqlSessionFailureReason.ACTIVE_QUOTA, quota.reason());
            var mapper = new org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper();
            try (var response = mapper.toResponse(quota)) {
                assertEquals(429, response.getStatus());
            }
            fixture.service.rejection = SourceAuthorityUnavailable.Reason.CAPACITY;
            var full = assertThrows(QueryRejectedException.class, () -> store.openOrReplay(OWNER, key));
            try (var response = mapper.toResponse(full)) {
                assertEquals(503, response.getStatus());
            }
            assertTrue(fixture.service.sessions.isEmpty());
            assertTrue(fixture.service.openReceipts.isEmpty());

            fixture.service.rejection = null;
            var opened = store.openOrReplay(OWNER, key);
            fixture.service.rejection = SourceAuthorityUnavailable.Reason.SQL_SESSION_ACTIVE_QUOTA;
            assertEquals(opened, store.openOrReplay(OWNER, key));
            fixture.service.rejection = SourceAuthorityUnavailable.Reason.CAPACITY;
            assertEquals(opened, store.openOrReplay(OWNER, key));
            assertEquals(1, fixture.service.sessions.size());
            assertEquals(1, fixture.service.openReceipts.size());

            var mutation = new SqlSessionState.Mutation(opId, opened.selection(), "schema", "analytics");
            assertThrows(QueryRejectedException.class, () -> store.set(OWNER, mutation));
            assertThrows(QueryRejectedException.class, () -> store.close(OWNER, opened.selection().sessionId()));
            assertTrue(fixture.service.assignmentReceipts.isEmpty());
            assertEquals(opened, store.activeHead(OWNER, opened.selection().sessionId()));
            fixture.service.rejection = null;
            var committed = store.set(OWNER, mutation);
            fixture.service.rejection = SourceAuthorityUnavailable.Reason.CAPACITY;
            assertEquals(committed, store.set(OWNER, mutation));
            assertEquals(1, fixture.service.assignmentReceipts.size());

            UUID sessionId = opened.selection().sessionId();
            fixture.service.rejection = SourceAuthorityUnavailable.Reason.SQL_SESSION_ACTIVE_QUOTA;
            var invalid = assertThrows(SqlSessionException.class, () -> store.close(OWNER, sessionId));
            assertEquals(SqlSessionFailureReason.UNAVAILABLE, invalid.reason());
            fixture.service.rejection = SourceAuthorityUnavailable.Reason.CONFLICT;
            fixture.service.readCapacity = true;
            assertThrows(QueryRejectedException.class, () -> store.activeHead(OWNER, sessionId));
            assertThrows(QueryRejectedException.class, () -> store.mutationReceipt(OWNER,
                    new SqlSessionState.ReceiptKey(sessionId, opId)));
            assertThrows(QueryRejectedException.class, () -> store.close(OWNER, sessionId));
            fixture.service.readCapacity = false;
            assertEquals(committed, store.activeHead(OWNER, sessionId));
        }
    }

    @Test
    void authorizedQuerySessionSetUsesExactAdmittedRevisionAndExecutionOwner() throws Exception {
        try (var fixture = new Fixture()) {
            String queryId = UUID.randomUUID().toString();
            var ddlOwner = new SourceCatalogIntentCodec.DdlOwner(
                    new ExecutionAnchor(queryId, "coord-1", "inc-1", 7L,
                            Instant.now().minusSeconds(1), Instant.now().plusSeconds(60)),
                    "33".repeat(32), 1L);
            var store = new MetaSqlSessionStore(
                    SelectedMetaScope.bind(fixture.client, ROUTE).sourceIssuerAuthority(),
                    id -> Optional.empty(), (session, mutation) -> ddlOwner);
            var opened = store.openOrReplay(OWNER,
                    new SqlSessionState.Open(Sha256Digests.sha256Hex("open-key-authorized"),
                            Map.of("catalog", "lake", "schema", "sales"), 60_000L));
            String raw = Sha256Digests.sha256Hex("raw-set-request");
            String scoped = Sha256Digests.sha256Hex("pangrova-sql-session-v1\0tenant-a\0"
                    + opened.selection().sessionId() + "\0" + opened.selection().revision() + "\0" + raw);
            var admission = new SqlSessionAdmission(queryId, opened, opened.properties(),
                    Optional.empty(), raw, scoped);
            var session = new QuerySession(queryId, opened.properties(),
                    new UserIdentity("alice", Set.of(), Map.of(), Instant.now()), "tenant-a",
                    Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                    java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(),
                    Optional.of(admission));
            var committed = store.set(session, new SqlSessionState.Mutation(queryId,
                    opened.selection(), "schema", "analytics"));
            assertEquals(1L, committed.selection().revision());
            assertEquals("analytics", committed.properties().get("schema"));
            assertThrows(SqlSessionException.class, () -> store.set(session,
                    new SqlSessionState.Mutation(queryId,
                            new SqlSessionState.Selection(opened.selection().sessionId(), 2),
                            "schema", "other")));
            var noAdmission = new MetaSqlSessionStore(
                    SelectedMetaScope.bind(fixture.client, ROUTE).sourceIssuerAuthority(),
                    id -> Optional.empty());
            SqlSessionException unavailable = assertThrows(SqlSessionException.class,
                    () -> noAdmission.set(session, new SqlSessionState.Mutation(queryId,
                            opened.selection(), "schema", "analytics")));
            assertEquals(SqlSessionFailureReason.UNAVAILABLE, unavailable.reason());
        }
    }

    @Test
    void rejectionMappingCoversEveryCanonicalSqlSessionFailureReason() {
        assertEquals(SqlSessionFailureReason.REVISION_CONFLICT,
                MetaSqlSessionStore.mapRejection(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_REVISION_CONFLICT));
        assertEquals(SqlSessionFailureReason.MUTATION_CONFLICT,
                MetaSqlSessionStore.mapRejection(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_MUTATION_CONFLICT));
        assertEquals(SqlSessionFailureReason.REVISION_LIMIT,
                MetaSqlSessionStore.mapRejection(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_REVISION_LIMIT));
        assertEquals(SqlSessionFailureReason.OPEN_CONFLICT,
                MetaSqlSessionStore.mapRejection(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_OPEN_CONFLICT));
        assertEquals(SqlSessionFailureReason.ACTIVE_QUOTA,
                MetaSqlSessionStore.mapRejection(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_ACTIVE_QUOTA));
        assertEquals(SqlSessionFailureReason.RECEIPT_EXPIRED,
                MetaSqlSessionStore.mapRejection(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_RECEIPT_EXPIRED));
        assertEquals(SqlSessionFailureReason.UNAVAILABLE,
                MetaSqlSessionStore.mapRejection(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_UNSPECIFIED));
    }

    private final class Fixture implements AutoCloseable {
        private final TestTlsAuthority authority;
        private final Server server;
        final InProcessSourceService service;
        final MetaClient client;

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var loopback = InetAddress.getLoopbackAddress();
            var serverId = authority.issueForMappedEndpoint("meta-server", "localhost", loopback);
            var clientId = authority.issueForMappedEndpoint("issuer-client", "localhost", loopback);
            String serverPin = leafSha256(serverId.certificateChain());
            String clientLeaf = leafSha256(clientId.certificateChain());
            service = new InProcessSourceService(clientLeaf);
            var ssl = GrpcSslContexts.forServer(serverId.certificateChain().toFile(), serverId.privateKey().toFile())
                    .trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE)
                    .build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress(loopback, 0))
                    .sslContext(ssl)
                    .addService(service)
                    .build()
                    .start();
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost", CLUSTER, GROUP,
                    authority.root(), clientId.certificateChain(), clientId.privateKey(), serverPin));
        }

        @Override
        public void close() throws Exception {
            client.close();
            server.shutdownNow();
            server.awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static final class InProcessSourceService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        private record SessionRecord(UUID id, long rev, Instant expiresAt, List<SourceSqlProperty> props,
                boolean closed, String openKeyHex) {}
        private record Assignment(SessionRecord revision, SourceSqlProperty property) {}

        private final byte[] clientLeafBytes;
        private final AtomicLong logIndex = new AtomicLong(10);
        private final Map<UUID, SessionRecord> sessions = new ConcurrentHashMap<>();
        private final Map<String, SessionRecord> openReceipts = new ConcurrentHashMap<>();
        private final Map<String, Assignment> assignmentReceipts = new ConcurrentHashMap<>();
        volatile boolean forceExpiredReceipt;
        volatile boolean readCapacity;
        volatile boolean actorAdmissionFull;
        volatile SourceAuthorityUnavailable.Reason rejection;

        InProcessSourceService(String clientLeafHex) {
            this.clientLeafBytes = HexFormat.of().parseHex(clientLeafHex);
        }

        @Override
        public void readCurrentSourceActor(ReadCurrentSourceActorRequest req,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            if (actorAdmissionFull) {
                out.onError(io.grpc.Status.RESOURCE_EXHAUSTED.asRuntimeException());
                return;
            }
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            long idx = logIndex.get();
            ReadRoute rootRoute = req.getRoute().toBuilder()
                    .setScopeId(ByteString.copyFromUtf8("system/root-directory/v1"))
                    .setOwnerEpoch(1)
                    .setDirectoryRevision(1)
                    .setAuthorityEpoch(1).build();
            ReadRoute regRoute = req.getRoute();
            out.onNext(ReadCurrentSourceActorResponse.newBuilder()
                    .setObservation(CurrentSourceActorObservation.newBuilder()
                            .setRoute(req.getRoute())
                            .setRootRoute(rootRoute)
                            .setRegistryRoute(regRoute)
                            .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(0).setIndex(idx))
                            .setObservedAt(instant(now))
                            .setExpiresAt(instant(now.plusSeconds(4)))
                            .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER)
                            .setCertificateSha256(ByteString.copyFrom(clientLeafBytes))
                            .setEnrollmentRevision(2L)
                            .setEnrollmentSha256(ByteString.copyFrom(HexFormat.of().parseHex("11".repeat(32))))
                            .setPermanentProcessSha256(ByteString.copyFrom(HexFormat.of().parseHex("22".repeat(32)))))
                    .build());
            out.onCompleted();
        }

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest req,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            byte[] body = req.getSession().getCanonicalOriginalBody().toByteArray();
            var buf = ByteBuffer.wrap(body);
            // Canonical session body: owner(tenant, principal) + issuer(cert32, rev8) + action(tag...).
            skipFrame(buf); // tenant
            skipFrame(buf); // principal
            buf.position(buf.position() + 32 + 8); // issuer cert + rev
            int actionTag = buf.get() & 0xFF;
            var reason = rejection;
            if (reason != null) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder().setReason(reason)).build());
                out.onCompleted();
                return;
            }
            long rev = logIndex.incrementAndGet();
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

            if (actionTag == 1) { // OPEN: uuid16, key32, properties, lifetimeMillis
                UUID sessionId = readUuid(buf);
                byte[] keyBytes = new byte[32];
                buf.get(keyBytes);
                String keyHex = HexFormat.of().formatHex(keyBytes);
                List<SourceSqlProperty> props = readProps(buf);
                long lifetimeMs = buf.getLong();
                SessionRecord existing = openReceipts.get(keyHex);
                if (existing != null) {
                    if (!existing.props().equals(props)) {
                        out.onNext(SourceAuthorityMutationResponse.newBuilder()
                                .setUnavailable(SourceAuthorityUnavailable.newBuilder()
                                        .setReason(SourceAuthorityUnavailable.Reason.CONFLICT)).build());
                        out.onCompleted();
                        return;
                    }
                    replyCommitted(out, req, rev, existing);
                    return;
                }
                Instant exp = now.plusMillis(lifetimeMs);
                SessionRecord created = new SessionRecord(sessionId, 0L, exp, props, false, keyHex);
                sessions.put(sessionId, created);
                openReceipts.put(keyHex, created);
                replyCommitted(out, req, rev, created);
            } else if (actionTag == 2) { // SET: uuid16, expectedRev8, operation text, DdlOwner, property
                UUID sessionId = readUuid(buf);
                long expectedRev = buf.getLong();
                String assignmentOp = readText(buf);
                // DdlOwner: executionId, ownerId, ownerIncarnation texts + fencingToken8 + cert32 + rev8
                skipFrame(buf);
                skipFrame(buf);
                skipFrame(buf);
                buf.position(buf.position() + 8 + 32 + 8);
                SessionRecord current = sessions.get(sessionId);
                if (current == null || current.closed() || current.rev() != expectedRev) {
                    out.onNext(SourceAuthorityMutationResponse.newBuilder()
                            .setUnavailable(SourceAuthorityUnavailable.newBuilder()
                                    .setReason(SourceAuthorityUnavailable.Reason.CONFLICT)).build());
                    out.onCompleted();
                    return;
                }
                SourceSqlProperty prop = readOneProp(buf);
                var updated = mergeProp(current.props(), prop);
                SessionRecord next = new SessionRecord(sessionId, expectedRev + 1,
                        current.expiresAt(), updated, false, current.openKeyHex());
                sessions.put(sessionId, next);
                assignmentReceipts.put(sessionId + ":" + assignmentOp, new Assignment(next, prop));
                replyCommitted(out, req, rev, next);
            } else if (actionTag == 3) { // CLOSE: uuid16
                UUID sessionId = readUuid(buf);
                SessionRecord current = sessions.get(sessionId);
                if (current == null) {
                    out.onNext(SourceAuthorityMutationResponse.newBuilder()
                            .setUnavailable(SourceAuthorityUnavailable.newBuilder()
                                    .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
                    out.onCompleted();
                    return;
                }
                SessionRecord closed = new SessionRecord(sessionId, current.rev(),
                        current.expiresAt(), current.props(), true, current.openKeyHex());
                sessions.put(sessionId, closed);
                replyCommitted(out, req, rev, closed);
            }
        }

        @Override
        public void readSourceSqlSession(ReadSourceSqlSessionRequest req,
                StreamObserver<ReadSourceSqlSessionResponse> out) {
            if (readCapacity) {
                out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                        .setUnavailable(SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.CAPACITY)).build());
                out.onCompleted();
                return;
            }
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            long idx = logIndex.get();
            switch (req.getPurposeCase()) {
                case ACTIVE_HEAD -> {
                    UUID id = toUuid(req.getSessionId());
                    SessionRecord rec = sessions.get(id);
                    if (rec == null || rec.closed()) {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                                .setUnavailable(SourceAuthorityUnavailable.newBuilder()
                                        .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
                    } else {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                                .setObservation(observation(req, idx, now, rec)
                                        .setActiveHead(SourceSqlSessionActiveHead.getDefaultInstance()))
                                .build());
                    }
                }
                case ASSIGNMENT_RECEIPT -> {
                    if (forceExpiredReceipt) {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                                .setRejected(SourceSqlSessionRejected.newBuilder()
                                        .setReason(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_RECEIPT_EXPIRED))
                                .build());
                        out.onCompleted();
                        return;
                    }
                    UUID id = toUuid(req.getSessionId());
                    String op = req.getAssignmentReceipt().getOriginalOperationId().toStringUtf8();
                    Assignment assignment = assignmentReceipts.get(id + ":" + op);
                    if (assignment == null) {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                                .setUnavailable(SourceAuthorityUnavailable.newBuilder()
                                        .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
                    } else {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                                .setObservation(observation(req, idx, now, assignment.revision())
                                        .setAssignedProperty(assignment.property())
                                        .setAssignmentReceipt(req.getAssignmentReceipt()))
                                .build());
                    }
                }
                case OPEN_RECEIPT -> {
                    String keyHex = HexFormat.of().formatHex(req.getOpenReceipt().getOriginalKeySha256().toByteArray());
                    SessionRecord rec = openReceipts.get(keyHex);
                    if (rec == null) {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                                .setUnavailable(SourceAuthorityUnavailable.newBuilder()
                                        .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
                    } else if (!rec.props().equals(req.getOpenReceipt().getOriginalPropertiesList())) {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                                .setRejected(SourceSqlSessionRejected.newBuilder()
                                        .setReason(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_OPEN_CONFLICT))
                                .build());
                    } else {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                                .setObservation(observation(req, idx, now, rec)
                                        .setOpenReceipt(req.getOpenReceipt()))
                                .build());
                    }
                }
                default -> out.onNext(ReadSourceSqlSessionResponse.newBuilder()
                        .setUnavailable(SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
            }
            out.onCompleted();
        }

        private static void replyCommitted(StreamObserver<SourceAuthorityMutationResponse> out,
                SourceAuthorityMutationRequest req, long rev, SessionRecord rec) {
            out.onNext(SourceAuthorityMutationResponse.newBuilder()
                    .setReceipt(SourceAuthorityMutationReceipt.newBuilder()
                            .setOperationId(req.getOperationId())
                            .setIntentSha256(req.getIntentSha256())
                            .setOriginalDeadline(req.getAbsoluteDeadline())
                            .setAppliedRevision(rev)
                            .setSqlSession(SourceSqlSessionOutcome.newBuilder()
                                    .setSessionId(fromUuid(rec.id()))
                                    .setRevision(rec.rev())
                                    .setExpiresAt(instant(rec.expiresAt()))
                                    .addAllProperties(rec.props())
                                    .setClosed(rec.closed())))
                    .build());
            out.onCompleted();
        }

        private static SourceSqlSessionObservation.Builder observation(ReadSourceSqlSessionRequest req,
                long idx, Instant now, SessionRecord rec) {
            return SourceSqlSessionObservation.newBuilder()
                    .setRoute(req.getRoute())
                    .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(0).setIndex(idx))
                    .setRowRevision(Math.max(1L, idx))
                    .setObservedAt(instant(now))
                    .setObservationExpiresAt(instant(now.plusSeconds(3)))
                    .setTenant(req.getTenant())
                    .setPrincipal(req.getPrincipal())
                    .setSessionId(fromUuid(rec.id()))
                    .setRevision(rec.rev())
                    .setExpiresAt(instant(rec.expiresAt()))
                    .addAllProperties(rec.props());
        }

        private static List<SourceSqlProperty> readProps(ByteBuffer buf) {
            int count = buf.get() & 0xFF;
            var list = new java.util.ArrayList<SourceSqlProperty>(count);
            for (int i = 0; i < count; i++) list.add(readOneProp(buf));
            return list;
        }

        private static SourceSqlProperty readOneProp(ByteBuffer buf) {
            int tag = buf.get() & 0xFF;
            String val = readText(buf);
            var b = SourceSqlProperty.newBuilder();
            switch (tag) {
                case 1 -> b.setCatalog(val);
                case 2 -> b.setSchema(val);
                case 3 -> b.setTimezone(val);
                case 4 -> b.setLocale(val);
                default -> throw new IllegalArgumentException("tag=" + tag);
            }
            return b.build();
        }

        private static List<SourceSqlProperty> mergeProp(List<SourceSqlProperty> existing, SourceSqlProperty update) {
            var map = new java.util.TreeMap<Integer, SourceSqlProperty>();
            for (var p : existing) map.put(p.getValueCase().getNumber(), p);
            map.put(update.getValueCase().getNumber(), update);
            return List.copyOf(map.values());
        }

        private static void skipFrame(ByteBuffer buf) {
            int len = buf.getShort() & 0xFFFF;
            buf.position(buf.position() + len);
        }

        private static String readText(ByteBuffer buf) {
            int len = buf.getShort() & 0xFFFF;
            byte[] out = new byte[len];
            buf.get(out);
            return new String(out, java.nio.charset.StandardCharsets.UTF_8);
        }

        private static UUID readUuid(ByteBuffer buf) {
            return new UUID(buf.getLong(), buf.getLong());
        }

        private static UUID toUuid(ByteString bytes) {
            var b = bytes.asReadOnlyByteBuffer();
            return new UUID(b.getLong(), b.getLong());
        }

        private static ByteString fromUuid(UUID id) {
            return ByteString.copyFrom(ByteBuffer.allocate(16)
                    .putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array());
        }
    }

    private static AnchorInstant instant(Instant t) {
        return AnchorInstant.newBuilder().setEpochSecond(t.getEpochSecond()).setNano(t.getNano()).build();
    }

    private static String leafSha256(Path pem) throws Exception {
        try (var input = Files.newInputStream(pem)) {
            var cert = CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256Hex(cert.getEncoded());
        }
    }
}
