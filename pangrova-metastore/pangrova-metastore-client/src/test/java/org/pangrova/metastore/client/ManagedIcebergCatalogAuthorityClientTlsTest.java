package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataReadSchema;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CreateNamespace;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.Intent;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ManagedIcebergCatalogObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergCatalogOutcome;
import org.pangrova.protocol.meta.v1.ManagedIcebergNamespaceNames;
import org.pangrova.protocol.meta.v1.ManagedIcebergNamespaceObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergProperty;
import org.pangrova.protocol.meta.v1.ManagedIcebergTableNames;
import org.pangrova.protocol.meta.v1.ManagedIcebergTableObservation;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Actual mTLS typed client transport for the managed Iceberg catalog RPCs,
 * including unknown-ACK resolution by exact original operation without a
 * resend. The peer is an in-process protocol fixture, not a live Rust root
 * ledger or external SDK catalog deployment.
 */
final class ManagedIcebergCatalogAuthorityClientTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final UUID TABLE_ID = UUID.fromString("01020304-0506-0708-1112-131415161718");
    private static final byte[] TABLE_UUID = java.nio.ByteBuffer.allocate(16)
            .putLong(TABLE_ID.getMostSignificantBits()).putLong(TABLE_ID.getLeastSignificantBits()).array();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void unknownAckReconcilesExactOriginalOperationWithoutResending(boolean serverCancelled) throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var intent = intent(client);
            var operation = ByteString.copyFrom(new byte[]{9, 8, 7, 6});
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            f.service.transportFailure = serverCancelled ? Status.CANCELLED : Status.UNKNOWN;
            var outcome = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Committed.class,
                    client.mutate(intent, operation, deadline, workflow(deadline)));
            assertEquals(1, outcome.receipt().namespaceRevision());
            assertEquals(0, outcome.receipt().headRevision());
            assertNull(outcome.receipt().metadataLocation());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            assertEquals(f.service.lastMutation, f.service.lastResolvedOriginal);
            assertEquals(f.service.lastMutation.getOperationId(), operation);
            var encoded = ManagedIcebergCatalogIntentCodec.original(intent, operation, deadline);
            assertEquals(encoded.intentSha256(), f.service.lastMutation.getIntentSha256());
            IntentEnvelopeAssertions.assertEnvelope(f.service.lastMutation.getManagedIceberg(), 40,
                    encoded.canonicalOriginalBody(), encoded.intentSha256());
            assertEquals(at(deadline), f.service.lastMutation.getAbsoluteDeadline());
            assertTrue(f.service.lastResolvedStatusDeadline.getEpochSecond() > 0);
            assertFalse(Instant.ofEpochSecond(f.service.lastResolvedStatusDeadline.getEpochSecond(),
                    f.service.lastResolvedStatusDeadline.getNano()).isAfter(deadline));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3", "oss"})
    void unknownInitialCreateAckResolvesExactOwnerAndMetadataWithoutResending(String scheme) throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            var operation = ByteString.copyFromUtf8("original-create");
            var root = scheme + "://bucket/table";
            var metadata = root + "/metadata/00000.json";
            var owner = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("original-create",
                    "coordinator", "process", 3, Instant.now().minusSeconds(1), deadline.plusSeconds(10)),
                    intent(client).coordinatorCertificate(), 1);
            var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, "04".repeat(32), 5,
                    java.util.Optional.empty());
            var action = new ManagedIcebergCatalogIntentCodec.CreateTable("raw", "events", TABLE_ID,
                    root, metadata, 2, java.util.Optional.of(permit));
            var original = client.intent("tenant-a", "alice", "lake", "inc", 3, action);
            f.service.catalogReceipt = ManagedIcebergCatalogOutcome.newBuilder()
                    .setAction(4).setCatalog("lake").setNamespace("raw").setTable("events")
                    .setTableUuid(ByteString.copyFrom(TABLE_UUID)).setNamespaceRevision(1)
                    .setHeadRevision(1).setMetadataLocation(metadata).build();
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            var outcome = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Committed.class,
                    client.mutate(original, operation, deadline, workflow(deadline)));
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            assertEquals(f.service.lastMutation, f.service.lastResolvedOriginal);
            assertEquals(operation, f.service.lastResolvedOriginal.getOperationId());
            assertEquals(ManagedIcebergCatalogIntentCodec.original(original, operation, deadline).intentSha256(),
                    f.service.lastResolvedOriginal.getIntentSha256());
            assertEquals(metadata, outcome.receipt().metadataLocation());
            assertEquals(1, outcome.receipt().headRevision());
        }
    }

    @Test
    void cancelledCallerAfterDispatchRetainsCommitUncertaintyWithoutAnotherRpc() throws Exception {
        try (var f = new Fixture(); var context = Context.current().withCancellation()) {
            var deadline = Instant.now().plusSeconds(20);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            f.service.beforeUnknownAck = () -> context.cancel(null);
            var result = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Unavailable.class,
                    context.call(() -> client.mutate(intent(client), deadline, workflow(deadline))));
            assertTrue(result.mayHaveCommitted());
            assertEquals(1, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
        }
    }

    @Test
    void receiptHeadCannotWrapAtTheSignedBoundaryOnCommitOrRenameReplay() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(30);
            var current = "s3://bucket/v1";
            var next = "s3://bucket/v2";
            var receipt = ManagedIcebergCatalogOutcome.newBuilder()
                    .setAction(5).setCatalog("lake").setNamespace("raw").setTable("events")
                    .setTableUuid(ByteString.copyFrom(TABLE_UUID)).setNamespaceRevision(1)
                    .setHeadRevision(Long.MAX_VALUE).setMetadataLocation(next);
            var last = client.intent("tenant-a", "alice", "lake", "inc", 3,
                    new ManagedIcebergCatalogIntentCodec.CommitTable("raw", "events", TABLE_ID,
                            Long.MAX_VALUE - 1, current, 2, next, java.util.Optional.empty()));
            f.service.catalogReceipt = receipt.build();
            var committed = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Committed.class,
                    client.mutate(last, deadline, workflow(deadline)));
            assertEquals(Long.MAX_VALUE, committed.receipt().headRevision());

            var commit = client.intent("tenant-a", "alice", "lake", "inc", 3,
                    new ManagedIcebergCatalogIntentCodec.CommitTable("raw", "events", TABLE_ID,
                            Long.MAX_VALUE, current, 2, next, java.util.Optional.empty()));
            f.service.catalogReceipt = receipt.setHeadRevision(Long.MIN_VALUE).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(commit, deadline, workflow(deadline))).getStatus().getCode());

            var rename = client.intent("tenant-a", "alice", "lake", "inc", 3,
                    new ManagedIcebergCatalogIntentCodec.RenameTable("raw", "events", TABLE_ID, Long.MAX_VALUE,
                            current, "clean", "clicks"));
            f.service.catalogReceipt = receipt.setAction(6).setMetadataLocation(current).build();
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(rename, deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(3, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            assertEquals(f.service.lastMutation, f.service.lastResolvedOriginal);
        }
    }

    @Test
    void sourceReceiptRejectsWrappedNamespaceBeforeProjection() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var publication = f.client.sourcePublicationAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(30);
            var alter = client.intent("tenant-a", "alice", "lake", "inc", 3,
                    new ManagedIcebergCatalogIntentCodec.AlterNamespace("raw", Long.MAX_VALUE,
                            Map.of("owner", "data"), List.of()));
            var original = publication.originalManagedIceberg(alter, ByteString.copyFromUtf8("alter"), deadline);
            f.service.catalogReceipt = f.service.catalogReceipt.toBuilder().setAction(2)
                    .setNamespaceRevision(Long.MIN_VALUE).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> publication.mutate(original, workflow(deadline))).getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> new ManagedIcebergCatalogAuthorityClient.Receipt(1, -1, null)).getStatus().getCode());
        }
    }

    @Test
    void oversizedMutationReplyDoesNotProveTheOriginalWasRejected() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            f.service.mutationMode = FixtureService.OVERSIZED_ACK;
            f.service.resolveMode = FixtureService.RESOLVE_MISSING;
            var outcome = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Unavailable.class,
                    client.mutate(intent(client), deadline, workflow(deadline)));
            assertTrue(outcome.mayHaveCommitted());
            assertEquals(f.service.lastMutation, f.service.lastResolvedOriginal);
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void lostAckCannotStartAStatusReadAfterTheOriginalMonotonicCap() throws Exception {
        try (var f = new Fixture()) {
            Instant now = Instant.now();
            Instant deadline = now.plusSeconds(20);
            var elapsed = new AtomicLong();
            var cap = Duration.ofSeconds(5);
            var workflow = MetaCallDeadline.fromOriginalSample(deadline, cap, now, 0, now,
                    Instant::now, elapsed::get);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            f.service.beforeUnknownAck = () -> elapsed.set(cap.toNanos());
            var outcome = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Unavailable.class,
                    client.mutate(intent(client), deadline, workflow));
            assertEquals(SourceAuthorityUnavailable.Reason.DEADLINE, outcome.reason());
            assertTrue(outcome.mayHaveCommitted());
            assertEquals(1, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
        }
    }

    @Test
    void statusDeadlineAndReturnedReceiptStayWithinOriginalRemainingBudget() throws Exception {
        try (var f = new Fixture()) {
            Instant now = Instant.now();
            Instant deadline = now.plusSeconds(20);
            var elapsed = new AtomicLong();
            var cap = Duration.ofSeconds(5);
            var workflow = MetaCallDeadline.fromOriginalSample(deadline, cap, now, 0, now,
                    Instant::now, elapsed::get);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            f.service.beforeUnknownAck = () -> elapsed.set(cap.minusSeconds(1).toNanos());
            f.service.beforeStatusReply = () -> elapsed.set(cap.toNanos());
            var outcome = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Unavailable.class,
                    client.mutate(intent(client), deadline, workflow));
            assertEquals(SourceAuthorityUnavailable.Reason.DEADLINE, outcome.reason());
            assertTrue(outcome.mayHaveCommitted());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            assertEquals(f.service.lastMutation, f.service.lastResolvedOriginal);
            var status = f.service.lastResolvedStatusDeadline;
            assertFalse(Instant.ofEpochSecond(status.getEpochSecond(), status.getNano())
                    .isAfter(f.service.statusReceivedAt.plusSeconds(1)));
        }
    }

    @Test
    void malformedStatusReceiptIsDataLossEvenWhenMutationAckWasLost() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            f.service.resolveMode = FixtureService.WRONG_RECEIPT_HEAD;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(intent(client), deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void malformedMissingReceiptTimeAfterLostAckIsDataLoss() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            f.service.resolveMode = FixtureService.RESOLVE_MISSING;
            var invalidTimes = List.of(
                    AnchorInstant.newBuilder().setEpochSecond(1).build(),
                    AnchorInstant.newBuilder().setEpochSecond(1).setNano(1_000_000_000).build(),
                    AnchorInstant.newBuilder().setEpochSecond(Long.MAX_VALUE).setNano(0).build());
            for (var invalid : invalidTimes) {
                var deadline = Instant.now().plusSeconds(20);
                f.service.missingObservedAt = () -> invalid;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.mutate(intent(client), deadline, workflow(deadline))).getStatus().getCode());
                assertEquals(f.service.lastMutation, f.service.lastResolvedOriginal);
            }
            assertEquals(invalidTimes.size(), f.service.mutations.get());
            assertEquals(invalidTimes.size(), f.service.resolutions.get());
        }
    }

    @Test
    void missingReceiptAtOneRevisionDoesNotExcludeALaterCommit() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            f.service.resolveMode = FixtureService.RESOLVE_MISSING;
            var outcome = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Unavailable.class,
                    client.mutate(intent(client), ByteString.copyFromUtf8("op-2"), deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.UNAVAILABLE, outcome.reason());
            assertTrue(outcome.mayHaveCommitted());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void statusDenialAfterServerTimeoutCannotProveTheMutationWasDenied() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            f.service.mutationMode = FixtureService.DEADLINE;
            f.service.resolveMode = FixtureService.DENIED;
            var outcome = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Unavailable.class,
                    client.mutate(intent(client), deadline, workflow(deadline)));
            assertTrue(outcome.mayHaveCommitted());
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, outcome.reason());
            assertEquals(f.service.lastMutation, f.service.lastResolvedOriginal);
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void conflictDeniedAndUnavailableOutcomesRemainDistinct() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var intent = intent(client);
            f.service.mutationMode = FixtureService.CONFLICT;
            assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Conflict.class,
                    client.mutate(intent, ByteString.copyFromUtf8("op-3"), deadline, workflow(deadline)));
            f.service.mutationMode = FixtureService.DENIED;
            assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Denied.class,
                    client.mutate(intent, ByteString.copyFromUtf8("op-4"), deadline, workflow(deadline)));
            f.service.mutationMode = FixtureService.UNAVAILABLE;
            var unavailable = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Unavailable.class,
                    client.mutate(intent, ByteString.copyFromUtf8("op-5"), deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.CAPACITY, unavailable.reason());
            assertFalse(unavailable.mayHaveCommitted());
            assertEquals(0, f.service.resolutions.get());
            f.service.mutationMode = FixtureService.WRONG_RECEIPT_HEAD;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(intent, ByteString.copyFromUtf8("op-6"), deadline,
                            workflow(deadline))).getStatus().getCode());
            f.service.mutationMode = FixtureService.UNKNOWN_ACK;
            f.service.transportFailure = Status.PERMISSION_DENIED;
            assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(intent, deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(5, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
        }
    }

    @Test
    void catalogSdkReadRejectsInjectedNameProjectionEvenOnAnOtherwiseValidRoster() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            f.service.projected = ManagedIcebergNamespaceNames.newBuilder()
                    .setAuthorizationRevision(7).addNames("raw").build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("tenant-a", "alice", "lake", "inc", 3,
                            new ManagedIcebergCatalogAuthorityClient.ListNamespaces(),
                            deadline, workflow(deadline))).getStatus().getCode());
        }
    }

    @Test
    void sdkCatalogReadsRejectInjectedTableNamesEvenOnMatchingRows() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            f.service.projectedTables = tableNames(List.of("events"));
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("tenant-a", "alice", "lake", "inc", 3,
                            new ManagedIcebergCatalogAuthorityClient.ListTables("raw"),
                            deadline, workflow(deadline))).getStatus().getCode());
        }
    }

    @Test
    void visibleNamespacesRejectAnInjectedTableProjection() throws Exception {
        try (var f = new Fixture()) {
            f.service.projected = ManagedIcebergNamespaceNames.newBuilder()
                    .setAuthorizationRevision(7).addNames("raw").build();
            f.service.projectedTables = tableNames(List.of("events"));
            assertInvalidProjection(f.client.managedIcebergCatalogAuthority(ROUTE), Instant.now().plusSeconds(20));
        }
    }

    private static ManagedIcebergTableNames tableNames(List<String> names) {
        return ManagedIcebergTableNames.newBuilder().setAuthorizationRevision(7)
                .setNamespace("raw").addAllNames(names).build();
    }

    @Test
    void visibleTablesBindParentAclAndReadBudgetWithoutReadingTableMetadata() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            var boundary = java.util.stream.IntStream.range(0, 1024).mapToObj(i -> "t" + (1000 + i)).toList();
            for (var names : List.of(List.<String>of(), List.of("a", "aa", "é", "雪", "\uE000", "🌱"), boundary)) {
                f.service.projectedTables = tableNames(names);
                var budget = workflow(deadline);
                var result = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleTables.class,
                        client.visibleTables("tenant-a", "alice", "lake", "raw", "inc", 3, 7, deadline, budget));
                assertEquals(names, result.names());
                assertThrows(UnsupportedOperationException.class, () -> result.names().add("other"));
                assertTrue(result.expiresAt().isAfter(Instant.now()));
                assertTrue(budget.remainingNanos() <= Duration.ofSeconds(4).toNanos());
                var request = f.service.lastRead;
                assertEquals("tenant-a", request.getTenant());
                assertEquals("alice", request.getPrincipal());
                assertEquals("lake", request.getCatalog());
                assertEquals(at(deadline), request.getAbsoluteDeadline());
                assertTrue(request.hasVisibleTables());
                assertFalse(request.hasListTables());
                assertEquals("raw", request.getVisibleTables().getNamespace());
                assertTrue(request.getVisibleTables().hasAuthorizationRevision());
                assertEquals(7, request.getVisibleTables().getAuthorizationRevision());
            }
            f.service.readMode = FixtureService.READ_DENIED;
            var denied = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.ReadUnavailable.class,
                    client.visibleTables("tenant-a", "alice", "lake", "raw", "inc", 3, 7, deadline,
                            workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, denied.reason());
            assertEquals(4, f.service.reads.get());
        }
    }

    @Test
    void visibleTablesRejectAbsentForeignOrMixedProjections() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            for (String parent : List.of("", "*", "__pangrova_materializations", "é".repeat(129))) {
                assertThrows(IllegalArgumentException.class, () -> client.visibleTables(
                        "tenant-a", "alice", "lake", parent, "inc", 3, 7, deadline, workflow(deadline)));
            }
            for (long revision : List.of(0L, -1L)) {
                assertThrows(IllegalArgumentException.class, () -> client.visibleTables(
                        "tenant-a", "alice", "lake", "raw", "inc", 3, revision, deadline, workflow(deadline)));
            }
            assertEquals(0, f.service.reads.get());
            assertInvalidTableProjection(client, deadline);
            f.service.projected = ManagedIcebergNamespaceNames.newBuilder().setAuthorizationRevision(7).build();
            assertInvalidTableProjection(client, deadline);
            var empty = tableNames(List.of());
            f.service.projectedTables = empty;
            assertInvalidTableProjection(client, deadline);
            f.service.projected = null;
            f.service.absentRoster = true;
            assertInvalidTableProjection(client, deadline);
            f.service.absentRoster = false;
            f.service.namespaceNames = List.of("raw");
            assertInvalidTableProjection(client, deadline);
            f.service.namespaceNames = List.of();
            for (int mode : List.of(FixtureService.READ_WRONG_SHAPE, FixtureService.READ_WRONG_TENANT,
                    FixtureService.READ_WRONG_INCARNATION, FixtureService.READ_WRONG_REVISION,
                    FixtureService.READ_BAD_TIME, FixtureService.READ_EXPIRY_TOO_LONG, FixtureService.READ_EXPIRED)) {
                f.service.readMode = mode;
                assertInvalidTableProjection(client, deadline);
            }
            f.service.readMode = FixtureService.READ_OK;
            for (var invalid : List.of(empty.toBuilder().clearNamespace(), empty.toBuilder().setNamespace("RAW"),
                    empty.toBuilder().clearAuthorizationRevision(), empty.toBuilder().setAuthorizationRevision(0),
                    empty.toBuilder().setAuthorizationRevision(6), empty.toBuilder().setAuthorizationRevision(8))) {
                f.service.projectedTables = invalid.build();
                assertInvalidTableProjection(client, deadline);
            }
        }
    }

    @Test
    void visibleTablesRejectInternalGenerationsWithoutHidingOrdinarySimilarNames() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            for (String name : List.of("__pangrova_mat_", "__PANGROVA_MAT_uuid", "__pg_dt_old", "__Pg_Dt_")) {
                f.service.projectedTables = tableNames(List.of(name));
                assertInvalidTableProjection(client, deadline);
            }
            var names = List.of("__pg_dt", "__pangrova_mat", "user__pangrova_mat_x");
            f.service.projectedTables = tableNames(names);
            var result = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleTables.class,
                    client.visibleTables("tenant-a", "alice", "lake", "raw", "inc", 3, 7, deadline,
                            workflow(deadline)));
            assertEquals(names, result.names());
        }
    }

    @Test
    void visibleTablesRejectMalformedDuplicateOversizedAndUnorderedNames() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            var oversized = java.util.stream.IntStream.range(0, 1025).mapToObj(i -> "t" + (1000 + i)).toList();
            for (var names : List.of(List.of(""), List.of("*"), List.of("é".repeat(129)), List.of("aa", "a"),
                    List.of("🌱", "\uE000"), List.of("a", "a"), oversized)) {
                f.service.projectedTables = tableNames(names);
                assertInvalidTableProjection(client, deadline);
            }
        }
    }

    private static void assertInvalidTableProjection(ManagedIcebergCatalogAuthorityClient client, Instant deadline) {
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> client.visibleTables("tenant-a", "alice", "lake", "raw", "inc", 3, 7, deadline,
                        workflow(deadline))).getStatus().getCode());
    }

    @Test
    void registeredCatalogListsRetainOriginalNameResultsAndRequests() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var namespaces = new MetadataReadSchema("catalog", "visible-namespaces", 1);
            var tables = new MetadataReadSchema("catalog", "visible-tables", 1);
            var namespaceRead = MetadataCatalogListRequest.visibleNamespaces(
                    namespaces, "tenant-a", "alice", "lake", "inc", 3, 7);
            var tableRead = MetadataCatalogListRequest.visibleTables(
                    tables, "tenant-a", "alice", "lake", "raw", "inc", 3, 7);
            assertEquals(namespaces, namespaceRead.schema());
            assertEquals(tables, tableRead.schema());
            var boundary = java.util.stream.IntStream.range(0, 1024).mapToObj(i -> "n" + (1000 + i)).toList();
            for (var names : List.of(List.<String>of(), List.of("a", "é", "雪", "\uE000", "🌱"), boundary)) {
                var deadline = Instant.now().plusSeconds(20);
                int reads = f.service.reads.get();
                f.service.projectedTables = null;
                f.service.projected = ManagedIcebergNamespaceNames.newBuilder()
                        .setAuthorizationRevision(7).addAllNames(names).build();
                var originalNamespaces = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleNamespaces.class,
                        client.visibleNamespaces("tenant-a", "alice", "lake", "inc", 3, 7, deadline,
                                workflow(deadline)));
                var originalNamespaceRequest = f.service.lastRead;
                var selectedNamespaces = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleNamespaces.class,
                        client.readList(namespaceRead, deadline, workflow(deadline)));
                assertEquals(names, originalNamespaces.names());
                assertEquals(originalNamespaces.names(), selectedNamespaces.names());
                assertEquals(originalNamespaceRequest, f.service.lastRead);

                f.service.projected = null;
                f.service.projectedTables = tableNames(names);
                var originalTables = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleTables.class,
                        client.visibleTables("tenant-a", "alice", "lake", "raw", "inc", 3, 7, deadline,
                                workflow(deadline)));
                var originalTableRequest = f.service.lastRead;
                var selectedTables = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleTables.class,
                        client.readList(tableRead, deadline, workflow(deadline)));
                assertEquals(names, originalTables.names());
                assertEquals(originalTables.names(), selectedTables.names());
                assertEquals(originalTableRequest, f.service.lastRead);
                assertEquals(reads + 4, f.service.reads.get());
            }
            int reads = f.service.reads.get();
            assertThrows(IllegalArgumentException.class, () -> MetadataCatalogListRequest.visibleNamespaces(
                    new MetadataReadSchema("catalog", "visible-namespaces", 2),
                    "tenant-a", "alice", "lake", "inc", 3, 7));
            assertEquals(reads, f.service.reads.get());
        }
    }

    @Test
    void visibleNamesBindTheAclAndCatalogWithoutReturningPropertiesOrTableLocations() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            var boundary = java.util.stream.IntStream.range(0, 1024).mapToObj(i -> "n" + (1000 + i)).toList();
            for (var names : List.of(List.<String>of(), List.of("a", "é", "雪", "\uE000", "🌱"), boundary)) {
                f.service.projected = ManagedIcebergNamespaceNames.newBuilder()
                        .setAuthorizationRevision(7).addAllNames(names).build();
                var budget = workflow(deadline);
                var result = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleNamespaces.class,
                        client.visibleNamespaces("tenant-a", "alice", "lake", "inc", 3, 7, deadline, budget));
                assertEquals(names, result.names());
                assertThrows(UnsupportedOperationException.class, () -> result.names().add("another"));
                assertTrue(result.expiresAt().isAfter(Instant.now()));
                assertTrue(budget.remainingNanos() <= Duration.ofSeconds(4).toNanos());
                var request = f.service.lastRead;
                assertEquals("tenant-a", request.getTenant());
                assertEquals("alice", request.getPrincipal());
                assertEquals("lake", request.getCatalog());
                assertEquals(at(deadline), request.getAbsoluteDeadline());
                assertTrue(request.hasVisibleNamespaces());
                assertTrue(request.getVisibleNamespaces().hasAuthorizationRevision());
                assertEquals(7, request.getVisibleNamespaces().getAuthorizationRevision());
            }
            f.service.readMode = FixtureService.READ_DENIED;
            var denied = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.ReadUnavailable.class,
                    client.visibleNamespaces("tenant-a", "alice", "lake", "inc", 3, 7, deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, denied.reason());
            assertEquals(4, f.service.reads.get());
        }
    }

    @Test
    void visibleNamesRejectMissingOrChangedAuthorityAndMixedReadPurposes() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            for (long revision : List.of(0L, -1L)) {
                assertThrows(IllegalArgumentException.class, () -> client.visibleNamespaces(
                        "tenant-a", "alice", "lake", "inc", 3, revision, deadline, workflow(deadline)));
            }
            assertEquals(0, f.service.reads.get());
            assertInvalidProjection(client, deadline);
            f.service.projected = ManagedIcebergNamespaceNames.getDefaultInstance();
            assertInvalidProjection(client, deadline);
            for (long revision : List.of(0L, 6L, 8L)) {
                f.service.projected = ManagedIcebergNamespaceNames.newBuilder()
                        .setAuthorizationRevision(revision).build();
                assertInvalidProjection(client, deadline);
            }
            f.service.projected = ManagedIcebergNamespaceNames.newBuilder().setAuthorizationRevision(7).build();
            f.service.absentRoster = true;
            assertInvalidProjection(client, deadline);
            f.service.absentRoster = false;
            f.service.namespaceNames = List.of("raw");
            assertInvalidProjection(client, deadline);
            f.service.namespaceNames = List.of();
            for (int mode : List.of(FixtureService.READ_WRONG_SHAPE, FixtureService.READ_WRONG_TENANT,
                    FixtureService.READ_WRONG_INCARNATION, FixtureService.READ_WRONG_REVISION,
                    FixtureService.READ_BAD_TIME, FixtureService.READ_EXPIRY_TOO_LONG, FixtureService.READ_EXPIRED)) {
                f.service.readMode = mode;
                assertInvalidProjection(client, deadline);
            }
        }
    }

    @Test
    void visibleNamesRejectReservedInvalidOversizedAndNoncanonicalUtf8Rosters() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            var oversized = java.util.stream.IntStream.range(0, 1025).mapToObj(i -> "n" + (1000 + i)).toList();
            for (var names : List.of(List.of("__pangrova_materializations"), List.of(""), List.of("*"),
                    List.of("é".repeat(129)), List.of("z", "aa"), List.of("🌱", "\uE000"), List.of("a", "a"),
                    oversized)) {
                f.service.projected = ManagedIcebergNamespaceNames.newBuilder()
                        .setAuthorizationRevision(7).addAllNames(names).build();
                assertInvalidProjection(client, deadline);
            }
        }
    }

    private static void assertInvalidProjection(ManagedIcebergCatalogAuthorityClient client, Instant deadline) {
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> client.visibleNamespaces("tenant-a", "alice", "lake", "inc", 3, 7, deadline,
                        workflow(deadline))).getStatus().getCode());
    }

    @Test
    void unicodeRosterUsesUnsignedUtf8AndEnforcesItemLimit() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(20);
            var query = new ManagedIcebergCatalogAuthorityClient.ListNamespaces();
            f.service.namespaceNames = List.of("a", "aa", "z", "é", "éa", "雪", "\uE000", "🌱");
            var result = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Observation.class,
                    client.read("tenant-a", "alice", "lake", "inc", 3, query, deadline, workflow(deadline)));
            assertEquals(f.service.namespaceNames, result.value().namespaces().stream()
                    .map(ManagedIcebergCatalogAuthorityClient.Namespace::namespace).toList());
            f.service.absentRoster = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("tenant-a", "alice", "lake", "inc", 3, query, deadline,
                            workflow(deadline))).getStatus().getCode());
            f.service.absentRoster = false;
            for (var names : List.of(List.of("🌱", "\uE000"), List.of("é", "é"),
                    java.util.stream.IntStream.range(0, 1025).mapToObj(i -> "n" + (1000 + i)).toList())) {
                f.service.namespaceNames = names;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.read("tenant-a", "alice", "lake", "inc", 3, query, deadline,
                                workflow(deadline))).getStatus().getCode());
            }
        }
    }

    @Test
    void boundedReadObservationDecodesPointerAndFailsClosedOnDenialOrMalformedCut() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var client = f.client.managedIcebergCatalogAuthority(ROUTE);
            var observation = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Observation.class,
                    client.read("tenant-a", "alice", "lake", "inc", 3,
                            new ManagedIcebergCatalogAuthorityClient.LoadTable("raw", "events"),
                            deadline, workflow(deadline)));
            assertTrue(observation.value().present());
            assertTrue(observation.expiresAt().isAfter(Instant.now()));
            var table = observation.value().tables().get(0);
            assertEquals("events", table.table());
            assertEquals(TABLE_ID.toString(), table.tableUuid());
            assertEquals(2, table.formatVersion());
            assertEquals(1, table.headRevision());
            assertEquals("file:///warehouse/raw/events/metadata/00001.metadata.json", table.metadataLocation());
            assertEquals("file:///warehouse/raw/events", table.location());
            IdentifierCheck.check(f.service.lastRead);
            var byId = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Observation.class,
                    client.read("tenant-a", "alice", "lake", "inc", 3,
                            new ManagedIcebergCatalogAuthorityClient.TableById(TABLE_ID),
                            deadline, workflow(deadline)));
            assertEquals(observation.value(), byId.value());
            assertEquals(ByteString.copyFrom(TABLE_UUID), f.service.lastRead.getTableById().getTableUuid());
            assertThrows(IllegalArgumentException.class,
                    () -> new ManagedIcebergCatalogAuthorityClient.TableById(new UUID(0, 0)));
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("tenant-a", "alice", "lake", "inc", 3,
                            new ManagedIcebergCatalogAuthorityClient.TableById(new UUID(0, 1)),
                            deadline, workflow(deadline))).getStatus().getCode());
            for (String bad : List.of("", table.metadataLocation())) {
                f.service.previousLocation = bad;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.read("tenant-a", "alice", "lake", "inc", 3,
                                new ManagedIcebergCatalogAuthorityClient.LoadTable("raw", "events"),
                                deadline, workflow(deadline))).getStatus().getCode());
            }
            f.service.previousLocation = null;

            f.service.readMode = FixtureService.READ_DENIED;
            var denied = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.ReadUnavailable.class,
                    client.read("tenant-a", "alice", "lake", "inc", 3,
                            new ManagedIcebergCatalogAuthorityClient.ListNamespaces(), deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, denied.reason());

            for (int mode : List.of(FixtureService.READ_EXPIRY_TOO_LONG, FixtureService.READ_WRONG_TENANT,
                    FixtureService.READ_UNSORTED_PROPERTIES, FixtureService.READ_WRONG_INCARNATION,
                    FixtureService.READ_WRONG_REVISION, FixtureService.READ_WRONG_SHAPE,
                    FixtureService.READ_BAD_TIME)) {
                f.service.readMode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.read("tenant-a", "alice", "lake", "inc", 3,
                                new ManagedIcebergCatalogAuthorityClient.ListNamespaces(), deadline,
                                workflow(deadline))).getStatus().getCode(), "mode " + mode);
            }
        }
    }

    private static final class IdentifierCheck {
        static void check(ReadManagedIcebergCatalogRequest request) {
            assertEquals("tenant-a", request.getTenant());
            assertEquals("alice", request.getPrincipal());
            assertEquals("lake", request.getCatalog());
            assertTrue(request.hasTable());
            assertEquals("raw", request.getTable().getNamespace());
            assertEquals("events", request.getTable().getTable());
        }
    }

    private static Intent intent(ManagedIcebergCatalogAuthorityClient client) {
        return client.intent("tenant-a", "alice", "lake", "inc", 3,
                new CreateNamespace("raw", Map.of("owner", "data")));
    }

    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
    }

    private static AnchorInstant at(Instant time) {
        return AnchorInstant.newBuilder().setEpochSecond(time.getEpochSecond()).setNano(time.getNano()).build();
    }

    private static final class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        static final int KNOWN = 0;
        static final int UNKNOWN_ACK = 1;
        static final int CONFLICT = 2;
        static final int DENIED = 3;
        static final int UNAVAILABLE = 4;
        static final int WRONG_RECEIPT_HEAD = 5;
        static final int DEADLINE = 6;
        static final int OVERSIZED_ACK = 7;
        static final int RESOLVE_KNOWN = 0;
        static final int RESOLVE_MISSING = 1;
        static final int READ_OK = 0;
        static final int READ_DENIED = 1;
        static final int READ_EXPIRY_TOO_LONG = 2;
        static final int READ_WRONG_TENANT = 3;
        static final int READ_UNSORTED_PROPERTIES = 4;
        static final int READ_WRONG_INCARNATION = 5;
        static final int READ_WRONG_REVISION = 6;
        static final int READ_WRONG_SHAPE = 7;
        static final int READ_BAD_TIME = 8;
        static final int READ_EXPIRED = 9;
        volatile ManagedIcebergNamespaceNames projected;
        volatile ManagedIcebergTableNames projectedTables;
        volatile String previousLocation;
        volatile boolean absentRoster;
        volatile List<String> namespaceNames = List.of();

        volatile ManagedIcebergCatalogOutcome catalogReceipt = ManagedIcebergCatalogOutcome.newBuilder()
                .setAction(1).setCatalog("lake").setNamespace("raw").setNamespaceRevision(1).build();
        volatile int mutationMode;
        volatile int resolveMode;
        volatile int readMode;
        volatile Status transportFailure = Status.UNKNOWN;
        volatile Runnable beforeUnknownAck = () -> {};
        volatile Runnable beforeStatusReply = () -> {};
        volatile Supplier<AnchorInstant> missingObservedAt = () -> at(Instant.now().minusMillis(10));
        volatile Instant statusReceivedAt;
        volatile SourceAuthorityMutationRequest lastMutation;
        volatile SourceAuthorityMutationRequest lastResolvedOriginal;
        volatile AnchorInstant lastResolvedStatusDeadline;
        volatile ReadManagedIcebergCatalogRequest lastRead;
        final AtomicInteger mutations = new AtomicInteger();
        final AtomicInteger resolutions = new AtomicInteger();
        final AtomicInteger reads = new AtomicInteger();

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            mutations.incrementAndGet();
            lastMutation = request;
            if (mutationMode == UNKNOWN_ACK) {
                beforeUnknownAck.run();
                out.onError(transportFailure.asRuntimeException());
                return;
            }
            var response = SourceAuthorityMutationResponse.newBuilder();
            switch (mutationMode) {
                case CONFLICT -> response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.CONFLICT));
                case DENIED -> response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED));
                case UNAVAILABLE -> response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.CAPACITY));
                case DEADLINE -> response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.DEADLINE));
                case OVERSIZED_ACK -> response.setReceipt(receipt(request, false).toBuilder()
                        .setOperationId(ByteString.copyFrom(new byte[RegistryClient.MAX_CHANNEL_MESSAGE_BYTES])));
                default -> response.setReceipt(receipt(request, mutationMode == WRONG_RECEIPT_HEAD));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            resolutions.incrementAndGet();
            statusReceivedAt = Instant.now();
            lastResolvedOriginal = request.getOriginal();
            lastResolvedStatusDeadline = request.getStatusDeadline();
            var response = ResolveSourceAuthorityResponse.newBuilder();
            if (resolveMode == DENIED) {
                response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED));
            } else if (resolveMode == RESOLVE_MISSING) {
                response.setMissing(SourceAuthorityMissing.newBuilder()
                        .setOperationId(request.getOriginal().getOperationId())
                        .setIntentSha256(request.getOriginal().getIntentSha256())
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(8))
                        .setObservedAt(missingObservedAt.get()));
            } else {
                response.setReceipt(receipt(request.getOriginal(), resolveMode == WRONG_RECEIPT_HEAD));
            }
            beforeStatusReply.run();
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void readManagedIcebergCatalog(ReadManagedIcebergCatalogRequest request,
                StreamObserver<ReadManagedIcebergCatalogResponse> out) {
            reads.incrementAndGet();
            lastRead = request;
            if (readMode == READ_DENIED) {
                out.onNext(ReadManagedIcebergCatalogResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
                out.onCompleted();
                return;
            }
            Instant now = Instant.now().minusMillis(10);
            var observation = ManagedIcebergCatalogObservation.newBuilder()
                    .setRoute(request.getRoute())
                    .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(8))
                    .setObservedAt(at(now))
                    .setObservationExpiresAt(at(readMode == READ_EXPIRY_TOO_LONG
                            ? now.plusSeconds(6) : now.plusSeconds(4)))
                    .setCatalog("lake")
                    .setCatalogIncarnation(readMode == READ_WRONG_INCARNATION ? "foreign" : "inc")
                    .setCatalogRevision(readMode == READ_WRONG_REVISION ? 4 : 3)
                    .setPresent(true);
            if (readMode == READ_BAD_TIME) {
                observation.setObservationExpiresAt(at(now).toBuilder().setEpochSecond(Long.MAX_VALUE));
            }
            if (readMode == READ_EXPIRED) observation.setObservationExpiresAt(at(now.plusMillis(1)));
            if (projected != null) observation.setVisibleNamespaces(projected);
            if (projectedTables != null) observation.setVisibleTables(projectedTables);
            if ((request.hasVisibleNamespaces() || request.hasVisibleTables())
                    && readMode != READ_WRONG_SHAPE && namespaceNames.isEmpty()) {
                observation.setPresent(!absentRoster);
            } else if (!namespaceNames.isEmpty()) {
                observation.setPresent(!absentRoster);
                for (String name : namespaceNames) {
                    observation.addNamespaces(ManagedIcebergNamespaceObservation.newBuilder()
                            .setNamespace(name).setRevision(1));
                }
            } else if (readMode == READ_WRONG_SHAPE || request.hasTable()
                    || request.hasTableById() || request.hasListTables()) {
                observation.addTables(readMode == READ_WRONG_SHAPE
                        ? ManagedIcebergTableObservation.newBuilder()
                                .setNamespace("raw").setTable("foreign")
                                .setTableUuid(ByteString.copyFrom(TABLE_UUID))
                                .setLocation("file:///warehouse/raw/events")
                                .setMetadataLocation("file:///warehouse/raw/events/metadata/00001.metadata.json")
                                .setFormatVersion(2).setHeadRevision(1)
                        : ManagedIcebergTableObservation.newBuilder()
                                .setNamespace("raw").setTable("events")
                                .setTableUuid(ByteString.copyFrom(TABLE_UUID))
                                .setLocation("file:///warehouse/raw/events")
                                .setMetadataLocation("file:///warehouse/raw/events/metadata/00001.metadata.json")
                                .setFormatVersion(2).setHeadRevision(1));
            } else {
                observation.addNamespaces(ManagedIcebergNamespaceObservation.newBuilder()
                        .setNamespace("raw")
                        .addProperties(ManagedIcebergProperty.newBuilder()
                                .setKey(readMode == READ_UNSORTED_PROPERTIES ? "z" : "a").setValue("b"))
                        .addProperties(ManagedIcebergProperty.newBuilder().setKey("m").setValue("n"))
                        .setRevision(2));
            }
            if (previousLocation != null) {
                observation.getTablesBuilder(0).setPreviousMetadataLocation(previousLocation);
            }
            var selected = observation.build();
            if (readMode == READ_WRONG_TENANT) {
                selected = selected.toBuilder().setRoute(request.getRoute().toBuilder()
                        .setClusterIncarnation(ByteString.copyFromUtf8("foreign"))).build();
            }
            var response = ReadManagedIcebergCatalogResponse.newBuilder().setObservation(selected).build();
            out.onNext(response);
            out.onCompleted();
        }

        private SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest request, boolean wrongHead) {
            return SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256())
                    .setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(8)
                    .setManagedIcebergCatalog(wrongHead
                            ? catalogReceipt.toBuilder().setHeadRevision(9).build() : catalogReceipt)
                    .build();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final FixtureService service = new FixtureService();

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).build().start();
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    new byte[]{1}, new byte[]{2},
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain())));
        }

        @Override public void close() throws Exception {
            client.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static String fingerprint(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return Sha256Digests.sha256Hex(
                    CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }
}
