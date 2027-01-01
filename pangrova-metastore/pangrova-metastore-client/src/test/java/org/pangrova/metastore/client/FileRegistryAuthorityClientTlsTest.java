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
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataReadSchema;
import org.pangrova.metastore.api.MetadataWriteSchema;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.FileSpaceSnapshot;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Refused;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.StorageProfileSnapshot;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Alter;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Create;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.CreateIfAbsent;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Drop;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.FileSpaceAction;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Rename;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.SetComment;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.SpaceType;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.StorageProfile;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.StorageProfileAction;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Unregister;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.FileRegistryCut;
import org.pangrova.protocol.meta.v1.FileRegistryFileSpace;
import org.pangrova.protocol.meta.v1.FileRegistryFileSpaceListObservation;
import org.pangrova.protocol.meta.v1.FileRegistryFileSpaceObservation;
import org.pangrova.protocol.meta.v1.FileRegistryMissing;
import org.pangrova.protocol.meta.v1.FileRegistryStorageProfile;
import org.pangrova.protocol.meta.v1.FileRegistryStorageProfileListObservation;
import org.pangrova.protocol.meta.v1.FileRegistryStorageProfileObservation;
import org.pangrova.protocol.meta.v1.FileRegistryStorageProfileOption;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadFileRegistryRequest;
import org.pangrova.protocol.meta.v1.ReadFileRegistryResponse;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceFileSpaceOutcome;
import org.pangrova.protocol.meta.v1.SourceStorageProfileOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class FileRegistryAuthorityClientTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final UUID SPACE_ID = UUID.fromString("01010101-0202-0303-0404-050505050505");
    private static final UUID PROFILE_INCARNATION = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final byte[] CERTIFICATE = HexFormat.of().parseHex("11".repeat(32));
    private static final SourceCoordinatorActor ACTOR = new SourceCoordinatorActor(CERTIFICATE, 3, "coord", "inc");
    private static final String FILE_GOLDEN =
            "111111111111111111111111111111111111111111111111111111111111111100000000000000030005636f6f72640003696e63010200046c616b65000372617700066576656e747300000000000100056669727374000677726974657200";
    private static final String PROFILE_GOLDEN =
            "111111111111111111111111111111111111111111111111111111111111111100000000000000030005636f6f72640003696e630100056d656469610200066275636b65740006707265666978001268747470733a2f2f73332e6578616d706c65000975732d656173742d310002001565787065637465642d6275636b65742d6f776e6572000c3132333435363738393031320011706174682d7374796c652d616363657373000566616c7365";

    @Test
    void coordinatorCertificateRequiresAnExactNonzeroDigestAndIsPrivate() {
        for (int length : new int[]{31, 32, 33}) {
            byte[] invalid = new byte[length];
            if (length != 32) invalid[0] = 1;
            assertThrows(IllegalArgumentException.class, () -> new SourceCoordinatorActor(invalid, 3, "coord", "inc"));
        }
        byte[] valid = new byte[32];
        valid[31] = 1;
        var actor = new SourceCoordinatorActor(valid, 3, "coord", "inc");
        valid[31] = 0;
        actor.certificateSha256()[31] = 0;
        assertEquals(1, actor.certificateSha256()[31]);
    }

    @Test
    void canonicalIntentBodiesMatchRustGoldenVectors() {
        Instant deadline = Instant.ofEpochSecond(200);
        FileSpaceAction create = new Create(SpaceType.STAGE, "lake", "raw", "events", false, "",
                "", true, "first", "writer", false);
        var file = SourceFileRegistryIntentCodec.fileSpace(ACTOR, create,
                ByteString.copyFromUtf8("op-1"), deadline);
        assertEquals(41, file.discriminator());
        assertEquals(FILE_GOLDEN, HexFormat.of().formatHex(file.canonicalOriginalBody().toByteArray()));
        assertEquals(deadline, file.originalDeadline());
        var profile = new StorageProfile("media", StorageType.S3, "bucket", "prefix",
                "https://s3.example", "us-east-1", Map.of("path-style-access", "false",
                "expected-bucket-owner", "123456789012"));
        var stored = SourceFileRegistryIntentCodec.storageProfile(ACTOR,
                new CreateIfAbsent(profile), ByteString.copyFromUtf8("op-2"), deadline);
        assertEquals(42, stored.discriminator());
        assertEquals(PROFILE_GOLDEN, HexFormat.of().formatHex(stored.canonicalOriginalBody().toByteArray()));
        assertThrows(IllegalArgumentException.class, () -> new Create(SpaceType.VOLUME, "lake", "raw", "v",
                true, "", "", false, "", "writer", false));
        assertThrows(IllegalArgumentException.class, () -> new Create(SpaceType.VOLUME, "lake", "raw", "v",
                false, "", "s3://bucket/x", false, "", "writer", false));
    }

    @Test
    void retainedStageRecheckUsesThePinnedOriginalAndCannotIssueAnotherHold() throws Exception {
        var source = new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "sales", "orders",
                "physical", "s3://bucket/t", "catalog", 1, 2, "03".repeat(32));
        var member = new StageImportAuthorityClient.Member("09".repeat(32), "0a".repeat(32), 11, "image/png");
        var selection = new StageImportAuthorityClient.Retained("foreground",
                new StageImportAuthorityClient.Owner("coord", "inc", 7), source, 4, "05".repeat(32),
                "06".repeat(32), "07".repeat(32), 8, "media", PROFILE_INCARNATION, java.util.Optional.of(member));
        try (var fixture = new Fixture()) {
            var client = fixture.client.fileRegistryAuthority(ROUTE).stageImports();
            var end = Instant.now().plusSeconds(20);
            fixture.service.transportFailure = Status.UNAVAILABLE;
            var acquired = client.retained(ACTOR, selection, true, end, workflow(end));
            assertInstanceOf(Found.class, acquired);
            assertEquals("4752fd675300faaaddb178df47d185ae92ed75ef2eb318434d6311d774e0ed19",
                    HexFormat.of().formatHex(fixture.service.recorded.getStageImportSha256().toByteArray()));
            assertEquals(1, fixture.service.resolutions.get());
            assertInstanceOf(Found.class, client.retained(ACTOR, selection, false, end, workflow(end)));
            fixture.service.readMode = 9;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.retained(ACTOR, selection, false, end, workflow(end))).getStatus().getCode());
            assertEquals(1, fixture.service.mutations.get());
        }
    }

    @Test
    void lostFileReadClaimResolvesOnlyItsOriginalPeerAndWindow() throws Exception {
        var read = new StageImportAuthorityClient.Reader(PROFILE_INCARNATION, "21".repeat(32), 9, 12,
                "worker", SPACE_ID.toString(), PROFILE_INCARNATION.toString());
        try (var f = new Fixture()) {
            var deadline = Instant.now().plusSeconds(30);
            f.service.transportFailure = Status.UNAVAILABLE;
            var stages = f.client.fileRegistryAuthority(ROUTE).stageImports();
            assertEquals(new Applied<>(2L, true), stages.reader(ACTOR, read,
                    StageImportAuthorityClient.ReadAction.CLAIM, null, deadline, workflow(deadline)));
            assertEquals("3db0cf93787d89bdb6d0e0e818a3eb975ac6385ae72514f003061d640238c487",
                    HexFormat.of().formatHex(f.service.recorded.getStageImportSha256().toByteArray()));
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            assertEquals(f.service.lastMutation.getOperationId(), f.service.lastResolve.getOriginal().getOperationId());
            assertThrows(IllegalArgumentException.class, () -> stages.reader(ACTOR, read,
                    StageImportAuthorityClient.ReadAction.ISSUE, null, deadline, workflow(deadline)));
            assertEquals(1, f.service.mutations.get());
        }
    }

    @Test
    void expiredMutationCannotBorrowALaterTransportDeadline() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            Instant expired = Instant.now().minusSeconds(1);
            Instant live = Instant.now().plusSeconds(30);
            var create = new Create(SpaceType.STAGE, "lake", "raw", "events",
                    false, "", "", true, "first", "writer", false);
            var profile = new SourceFileRegistryIntentCodec.StorageProfile("media", StorageType.S3, "bucket",
                    "prefix", "https://s3.example", "us-east-1", Map.of());
            assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                    () -> client.mutateFileSpace(ACTOR, create, SourceFileRegistryIntentCodec.newOperationId(),
                            expired, workflow(live))).getStatus().getCode());
            assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                    () -> client.mutateStorageProfile(ACTOR, new CreateIfAbsent(profile),
                            SourceFileRegistryIntentCodec.newOperationId(), expired, workflow(live)))
                    .getStatus().getCode());
            assertNull(f.service.lastMutation);
        }
    }

    @Test
    void lostFileSpaceAckResolvesTheOriginalWithinTheCallerBudget() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var create = new Create(SpaceType.STAGE, "lake", "raw", "events", false,
                    "", "", true, "first", "writer", false);
            var deadline = Instant.now().plusSeconds(60);
            var budget = workflow(deadline);
            var latest = Instant.now().plusSeconds(15);
            f.service.unavailable = true;
            var command = MetadataConfirmedWriteRequest.fileSpaceDefinition(
                    new MetadataWriteSchema("file-space", "definition", 1), ACTOR, create,
                    SourceFileRegistryIntentCodec.newOperationId(), deadline);
            var applied = assertInstanceOf(Applied.class, client.mutateFileSpace(command, budget));
            assertEquals(SPACE_ID, assertInstanceOf(FileSpaceSnapshot.class, applied.value()).id());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            assertEquals(f.service.lastMutation, f.service.lastResolve.getOriginal());
            assertTrue(!MetaWireCodec.decodeInstant(f.service.lastResolve.getStatusDeadline()).isAfter(latest));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lostProfileAckResolvesTheOriginalWithoutResubmitting(boolean serverCancelled) throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var profile = new StorageProfile("media", StorageType.S3, "bucket",
                    "prefix", "https://s3.example", "us-east-1", Map.of("expected-bucket-owner",
                    "123456789012", "path-style-access", "false"));
            var deadline = Instant.now().plusSeconds(60);
            f.service.transportFailure = serverCancelled ? Status.CANCELLED : Status.DEADLINE_EXCEEDED;
            var command = MetadataConfirmedWriteRequest.storageProfileDefinition(
                    new MetadataWriteSchema("storage-profile", "definition", 1), ACTOR,
                    new CreateIfAbsent(profile), SourceFileRegistryIntentCodec.newOperationId(), deadline);
            var applied = assertInstanceOf(Applied.class, client.mutateStorageProfile(command, workflow(deadline)));
            assertEquals(PROFILE_INCARNATION,
                    assertInstanceOf(StorageProfileSnapshot.class, applied.value()).incarnationId());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            assertEquals(f.service.lastMutation, f.service.lastResolve.getOriginal());
        }
    }

    @Test
    void cancelledCallerAfterFileDispatchCannotIssueAStatusRead() throws Exception {
        try (var f = new Fixture(); var context = Context.current().withCancellation()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            var operation = SourceFileRegistryIntentCodec.newOperationId();
            var create = new Create(SpaceType.STAGE, "lake", "raw", "events", false,
                    "", "", true, "first", "writer", false);
            f.service.afterRecord = () -> context.cancel(null);
            f.service.transportFailure = Status.CANCELLED;
            var failure = assertThrows(StatusRuntimeException.class, () -> context.call(() ->
                    client.mutateFileSpace(ACTOR, create, operation, deadline, workflow(deadline))));
            assertEquals(Status.Code.CANCELLED, failure.getStatus().getCode());
            assertEquals(operation, f.service.recorded.getOperationId());
            assertEquals(1, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
        }
    }

    @Test
    void profileReplyOverflowDoesNotTurnArgumentErrorsIntoUnknownCommits() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            // A short create-if-absent request can return a much larger existing profile.
            StorageProfileAction create = new CreateIfAbsent(new StorageProfile("media", StorageType.S3,
                    "bucket", "prefix", "https://s3.example", "us-east-1", Map.of()));
            var existing = FixtureService.profile().toBuilder();
            for (int i = 0; i < 9; i++) {
                existing.addOptions(FileRegistryStorageProfileOption.newBuilder()
                        .setKey("provider-" + i).setValue("a".repeat(2048)));
            }
            f.service.existingProfile = existing.build();
            f.service.transportFailure = Status.OUT_OF_RANGE;
            var applied = assertInstanceOf(Applied.class, client.mutateStorageProfile(ACTOR, create,
                    SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)));
            assertTrue(f.service.recorded.getSerializedSize() > 16 * 1024);
            assertEquals(11, assertInstanceOf(StorageProfileSnapshot.class, applied.value()).options().size());
            assertEquals(f.service.lastMutation, f.service.lastResolve.getOriginal());
            var file = new Create(SpaceType.STAGE, "lake", "raw", "events", false,
                    "", "", true, "first", "writer", false);
            assertEquals(Status.Code.OUT_OF_RANGE, assertThrows(StatusRuntimeException.class,
                    () -> client.mutateFileSpace(ACTOR, file, SourceFileRegistryIntentCodec.newOperationId(),
                            deadline, workflow(deadline))).getStatus().getCode());
            f.service.transportFailure = Status.INVALID_ARGUMENT;
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                    () -> client.mutateStorageProfile(ACTOR, create, SourceFileRegistryIntentCodec.newOperationId(),
                            deadline, workflow(deadline))).getStatus().getCode());
            f.service.transportFailure = Status.PERMISSION_DENIED;
            assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(StatusRuntimeException.class,
                    () -> client.mutateStorageProfile(ACTOR, create, SourceFileRegistryIntentCodec.newOperationId(),
                            deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(4, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void unresolvedFileMutationRemainsUnknownAndForeignReceiptIsRejected() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var create = new Create(SpaceType.STAGE, "lake", "raw", "events", false,
                    "", "", true, "first", "writer", false);
            var deadline = Instant.now().plusSeconds(60);
            f.service.unavailable = true;
            for (var resolution : List.of(Resolution.MISSING, Resolution.UNAVAILABLE, Resolution.FOREIGN)) {
                f.service.resolution = resolution;
                var failure = assertThrows(StatusRuntimeException.class, () -> client.mutateFileSpace(
                        ACTOR, create, SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)));
                assertEquals(resolution == Resolution.FOREIGN ? Status.Code.DATA_LOSS : Status.Code.UNKNOWN,
                        failure.getStatus().getCode());
                assertEquals(f.service.lastMutation, f.service.lastResolve.getOriginal());
            }
            assertEquals(3, f.service.mutations.get());
            assertEquals(3, f.service.resolutions.get());
        }
    }

    @Test
    void fileReceiptsBindTheOriginalObjectOnDirectAndResolvedReplies() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            var returned = SourceFileSpaceOutcome.newBuilder().setChanged(true).setSpace(f.service.fileSpace());
            for (boolean resolve : List.of(false, true)) {
                f.service.unavailable = resolve;
                for (var action : List.<FileSpaceAction>of(
                        new Create(SpaceType.VOLUME, "lake", "raw", "events", false,
                                "", "", false, "first", "writer", false),
                        new Alter(SpaceType.STAGE, "other", "raw", "events", new SetComment("first")),
                        new Rename(SpaceType.STAGE, "lake", "raw", "events", "archived"),
                        new Drop(SpaceType.STAGE, "lake", "other", "events", true))) {
                    f.service.fileOutcome = returned.setAction(action.tag()).build();
                    assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                            () -> client.mutateFileSpace(ACTOR, action, SourceFileRegistryIntentCodec.newOperationId(),
                                    deadline, workflow(deadline))).getStatus().getCode());
                }
                var rename = new Rename(SpaceType.STAGE, "lake", "raw", "archived", "events");
                f.service.fileOutcome = returned.setAction(rename.tag()).build();
                assertInstanceOf(Applied.class, client.mutateFileSpace(ACTOR, rename,
                        SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)));
                f.service.fileOutcome = SourceFileSpaceOutcome.newBuilder().setAction(4).setChanged(false).build();
                var drop = new Drop(SpaceType.STAGE, "lake", "raw", "events", false);
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.mutateFileSpace(ACTOR, drop, SourceFileRegistryIntentCodec.newOperationId(),
                                deadline, workflow(deadline))).getStatus().getCode());
                var optionalDrop = new Drop(SpaceType.STAGE, "lake", "raw", "events", true);
                var missing = assertInstanceOf(Applied.class, client.mutateFileSpace(ACTOR, optionalDrop,
                        SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)));
                assertFalse(missing.changed());
                assertNull(missing.value());
                var create = new Create(SpaceType.STAGE, "lake", "raw", "events", false,
                        "", "", false, "proposed", "writer", true);
                f.service.fileOutcome = returned.clone().setAction(create.tag()).setChanged(false).build();
                var existing = assertInstanceOf(Applied.class, client.mutateFileSpace(ACTOR, create,
                        SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)));
                assertFalse(existing.changed());
                assertEquals("first", assertInstanceOf(FileSpaceSnapshot.class, existing.value()).comment());
            }
            assertEquals(16, f.service.mutations.get());
            assertEquals(8, f.service.resolutions.get());
        }
    }

    @Test
    void profileReceiptsBindTheOriginalObjectOnDirectAndResolvedReplies() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            var create = new CreateIfAbsent(new StorageProfile("media", StorageType.S3,
                    "bucket", "prefix", "https://s3.example", "us-east-1", Map.of()));
            var stored = FixtureService.profile();
            var other = stored.toBuilder().setName("other").build();
            var later = stored.toBuilder().clearOptions().setRevision(2).build();
            var existing = SourceStorageProfileOutcome.newBuilder().setAction(create.tag())
                    .setProfile(stored).setChanged(false).build();
            for (boolean resolve : List.of(true, false)) {
                f.service.unavailable = resolve;
                // A prior definition under the requested name may differ from the proposed one.
                f.service.profileOutcome = existing;
                var applied = assertInstanceOf(Applied.class, client.mutateStorageProfile(ACTOR, create,
                        SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)));
                assertFalse(applied.changed());
                assertEquals(2, assertInstanceOf(StorageProfileSnapshot.class, applied.value()).options().size());
                for (var wrong : List.of(
                        existing.toBuilder().setProfile(other).build(),
                        existing.toBuilder().setChanged(true).build(),
                        existing.toBuilder().setChanged(true).setProfile(later).build())) {
                    f.service.profileOutcome = wrong;
                    assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                            () -> client.mutateStorageProfile(ACTOR, create,
                                    SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)))
                            .getStatus().getCode());
                }
                var drop = new Unregister("media");
                f.service.profileOutcome = existing.toBuilder().setAction(drop.tag())
                        .setChanged(true).setProfile(other).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.mutateStorageProfile(ACTOR, drop, SourceFileRegistryIntentCodec.newOperationId(),
                                deadline, workflow(deadline))).getStatus().getCode());
            }
            assertEquals(10, f.service.mutations.get());
            assertEquals(5, f.service.resolutions.get());
        }
    }

    @Test
    void exactRegistryReadsRejectForeignObjectsAtAValidCut() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            // The same authenticated route and cut return SPACE_ID and media at PROFILE_INCARNATION/1.
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findFileSpaceById(PROFILE_INCARNATION, deadline, workflow(deadline)))
                    .getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findFileSpaceByName(SpaceType.STAGE, "lake", "raw", "other",
                            deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findStorageProfileCurrent("other", deadline, workflow(deadline)))
                    .getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findStorageProfileRevision("other", PROFILE_INCARNATION, 1,
                            deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findStorageProfileRevision("media", SPACE_ID, 1,
                            deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findStorageProfileRevision("media", PROFILE_INCARNATION, 2,
                            deadline, workflow(deadline))).getStatus().getCode());
        }
    }

    @Test
    void fileRegistryListsRejectForeignOrRepeatedObjects() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.listFileSpaces(SpaceType.VOLUME, null, null, deadline, workflow(deadline)))
                    .getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.listFileSpaces(SpaceType.STAGE, "other", null, deadline, workflow(deadline)))
                    .getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.listFileSpaces(SpaceType.STAGE, null, "other", deadline, workflow(deadline)))
                    .getStatus().getCode());
            assertInstanceOf(Found.class, client.listFileSpaces(SpaceType.STAGE, null, "raw",
                    deadline, workflow(deadline)));
            var space = f.service.fileSpace();
            var anotherId = space.toBuilder().setFileSpaceId(ByteString.copyFrom(uuidBytes(PROFILE_INCARNATION)))
                    .setManagedRoot("managed/stages/" + PROFILE_INCARNATION).build();
            for (var repeated : List.of(space.toBuilder().setName("later").build(), anotherId)) {
                f.service.listedSpaces = List.of(space, repeated);
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.listFileSpaces(SpaceType.STAGE, null, null, deadline, workflow(deadline)))
                        .getStatus().getCode());
            }
            var profile = FixtureService.profile();
            f.service.listedProfiles = List.of(profile, profile.toBuilder().setRevision(2).build());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.listStorageProfiles(deadline, workflow(deadline))).getStatus().getCode());
        }
    }

    @Test
    void registeredFileSpaceListPreservesAnEmptyCompleteObservation() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            var schema = new MetadataReadSchema("file-space", "definitions", 1);
            var request = MetadataFileSpaceListRequest.definitions(schema, SpaceType.STAGE, null, null);
            assertEquals(schema, request.schema());
            f.service.listedSpaces = List.of();
            var found = assertInstanceOf(Found.class, client.readList(request, deadline, workflow(deadline)));
            assertEquals(List.of(), found.value());
            assertThrows(IllegalArgumentException.class, () -> MetadataFileSpaceListRequest.definitions(
                    new MetadataReadSchema("file-space", "definitions", 2), SpaceType.STAGE, null, null));
        }
    }

    @Test
    void registryListsRejectDescendingDistinctKeys() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            var space = f.service.fileSpace();
            var other = space.toBuilder().setFileSpaceId(ByteString.copyFrom(uuidBytes(PROFILE_INCARNATION)))
                    .setManagedRoot("managed/stages/" + PROFILE_INCARNATION).setName("later").build();
            // Each tuple is smaller at its first differing component, even if a later component increases.
            for (var earlier : List.of(other.toBuilder().setCatalog("archive").build(),
                    other.toBuilder().setSchema("archive").build(), other.toBuilder().setName("archive").build())) {
                f.service.listedSpaces = List.of(earlier, space);
                assertInstanceOf(Found.class, client.listFileSpaces(SpaceType.STAGE, null, null,
                        deadline, workflow(deadline)));
                f.service.listedSpaces = List.of(space, earlier);
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.listFileSpaces(SpaceType.STAGE, null, null, deadline, workflow(deadline)))
                        .getStatus().getCode());
            }
            var profile = FixtureService.profile();
            var earlier = profile.toBuilder().setName("archive")
                    .setIncarnationId(ByteString.copyFrom(uuidBytes(SPACE_ID))).build();
            f.service.listedProfiles = List.of(profile, earlier);
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.listStorageProfiles(deadline, workflow(deadline))).getStatus().getCode());
        }
    }

    @Test
    void registryListsPreserveTheServersCanonicalUtf8Order() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.fileRegistryAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(60);
            // UTF-16 string comparison would reverse these two legal names.
            String first = Character.toString(0xe000);
            String last = Character.toString(0x10000);
            var profile = FixtureService.profile();
            f.service.listedProfiles = List.of(profile.toBuilder().setName(first).build(),
                    profile.toBuilder().setName(last)
                            .setIncarnationId(ByteString.copyFrom(uuidBytes(SPACE_ID))).build());
            var result = assertInstanceOf(Found.class, client.listStorageProfiles(deadline, workflow(deadline)));
            var profiles = assertInstanceOf(List.class, result.value());
            assertEquals(first, assertInstanceOf(StorageProfileSnapshot.class, profiles.get(0)).name());
            assertEquals(last, assertInstanceOf(StorageProfileSnapshot.class, profiles.get(1)).name());
        }
    }

    @Test
    void fileSpaceAndProfileLifecycleUseAuthenticatedTlsAndExactReadback() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(60);
            var client = f.client.fileRegistryAuthority(ROUTE);
            @SuppressWarnings("unchecked")
            Applied<FileSpaceSnapshot> created = (Applied<FileSpaceSnapshot>) assertInstanceOf(Applied.class,
                    client.mutateFileSpace(MetadataConfirmedWriteRequest.fileSpaceDefinition(
                            new MetadataWriteSchema("file-space", "definition", 1), ACTOR,
                            new Create(SpaceType.STAGE, "lake", "raw", "events",
                                    false, "", "", true, "first", "writer", false),
                            SourceFileRegistryIntentCodec.newOperationId(), deadline), workflow(deadline)));
            assertTrue(created.changed());
            FileSpaceSnapshot space = created.value();
            assertEquals(SPACE_ID, space.id());
            assertEquals(SpaceType.STAGE, space.spaceType());
            assertEquals("lake", space.catalog());
            assertEquals("raw", space.schema());
            assertEquals("events", space.name());
            assertTrue(space.directoryEnabled());
            assertEquals("managed/stages/" + SPACE_ID, space.managedRoot());
            assertEquals("first", space.comment());
            assertNotNull(f.service.lastMutation);
            assertTrue(f.service.lastMutation.hasFileSpace());
            var encodedFile = SourceFileRegistryIntentCodec.fileSpace(ACTOR,
                    new Create(SpaceType.STAGE, "lake", "raw", "events", false, "", "", true,
                            "first", "writer", false), f.service.lastMutation.getOperationId(), deadline);
            assertEquals(encodedFile.intentSha256(), f.service.lastMutation.getIntentSha256());
            IntentEnvelopeAssertions.assertEnvelope(f.service.lastMutation.getFileSpace(), 41,
                    encodedFile.canonicalOriginalBody(), encodedFile.intentSha256());

            var byId = assertInstanceOf(Found.class, client.findFileSpaceById(SPACE_ID, deadline,
                    workflow(deadline)));
            assertEquals(space, byId.value());
            var byName = assertInstanceOf(Found.class, client.findFileSpaceByName(SpaceType.STAGE, "lake",
                    "raw", "events", deadline, workflow(deadline)));
            assertEquals(space, byName.value());
            var listed = assertInstanceOf(Found.class, client.readList(MetadataFileSpaceListRequest.definitions(
                    new MetadataReadSchema("file-space", "definitions", 1), SpaceType.STAGE, "lake", "raw"),
                    deadline, workflow(deadline)));
            assertEquals(List.of(space), listed.value());
            var missing = assertInstanceOf(Missing.class, client.findFileSpaceById(
                    UUID.fromString("99999999-9999-4999-8999-999999999999"), deadline, workflow(deadline)));

            var profile = new SourceFileRegistryIntentCodec.StorageProfile("media", StorageType.S3, "bucket",
                    "prefix", "https://s3.example", "us-east-1", Map.of("expected-bucket-owner",
                    "123456789012", "path-style-access", "false"));
            @SuppressWarnings("unchecked")
            Applied<StorageProfileSnapshot> stored = (Applied<StorageProfileSnapshot>) assertInstanceOf(
                    Applied.class, client.mutateStorageProfile(MetadataConfirmedWriteRequest.storageProfileDefinition(
                            new MetadataWriteSchema("storage-profile", "definition", 1), ACTOR,
                            new CreateIfAbsent(profile), SourceFileRegistryIntentCodec.newOperationId(), deadline),
                            workflow(deadline)));
            assertTrue(stored.changed());
            StorageProfileSnapshot snapshot = stored.value();
            assertEquals("media", snapshot.name());
            assertEquals(StorageType.S3, snapshot.storageType());
            assertEquals(PROFILE_INCARNATION, snapshot.incarnationId());
            assertEquals(1, snapshot.revision());
            assertEquals(Map.of("expected-bucket-owner", "123456789012", "path-style-access", "false"),
                    snapshot.options());
            assertTrue(f.service.lastMutation.hasStorageProfile());
            var encodedProfile = SourceFileRegistryIntentCodec.storageProfile(ACTOR, new CreateIfAbsent(profile),
                    f.service.lastMutation.getOperationId(), deadline);
            assertEquals(encodedProfile.intentSha256(), f.service.lastMutation.getIntentSha256());
            IntentEnvelopeAssertions.assertEnvelope(f.service.lastMutation.getStorageProfile(), 42,
                    encodedProfile.canonicalOriginalBody(), encodedProfile.intentSha256());
            var current = assertInstanceOf(Found.class, client.findStorageProfileCurrent("media", deadline,
                    workflow(deadline)));
            assertEquals(snapshot, current.value());
            var revision = assertInstanceOf(Found.class, client.findStorageProfileRevision("media",
                    PROFILE_INCARNATION, 1, deadline, workflow(deadline)));
            assertEquals(snapshot, revision.value());
            var profiles = assertInstanceOf(Found.class, client.listStorageProfiles(deadline, workflow(deadline)));
            assertEquals(List.of(snapshot), profiles.value());
            var absent = assertInstanceOf(Missing.class, client.findStorageProfileCurrent("absent", deadline,
                    workflow(deadline)));

            f.service.mutationMode = 1;
            var refused = assertInstanceOf(Refused.class, client.mutateFileSpace(ACTOR,
                    new Create(SpaceType.STAGE, "lake", "raw", "events", false, "", "", true, "first",
                            "writer", false), SourceFileRegistryIntentCodec.newOperationId(), deadline,
                    workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.CONFLICT, refused.reason());
            assertEquals(0, f.service.resolutions.get());
            f.service.readMode = 1;
            var rejected = assertInstanceOf(Rejected.class, client.findFileSpaceByName(SpaceType.STAGE,
                    "lake", "raw", "events", deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.UNAVAILABLE, rejected.reason());
            f.service.readMode = 2;
            assertInstanceOf(Missing.class, client.findFileSpaceById(SPACE_ID, deadline, workflow(deadline)));
            f.service.readMode = 3;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findFileSpaceById(SPACE_ID, deadline, workflow(deadline)))
                    .getStatus().getCode());
            f.service.readMode = 4;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.listFileSpaces(SpaceType.STAGE, null, null, deadline, workflow(deadline)))
                    .getStatus().getCode());
            f.service.readMode = 5;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findStorageProfileCurrent("media", deadline, workflow(deadline)))
                    .getStatus().getCode());
            f.service.readMode = 6;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.findFileSpaceById(SPACE_ID, deadline, workflow(deadline)))
                    .getStatus().getCode());
            f.service.readMode = 7;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.listFileSpaces(SpaceType.STAGE, null, null, deadline, workflow(deadline)))
                    .getStatus().getCode());
            f.service.mutationMode = 2;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.mutateFileSpace(ACTOR, new Create(SpaceType.STAGE, "lake", "raw", "events",
                            false, "", "", true, "first", "writer", false),
                            SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)))
                    .getStatus().getCode());
        }
    }

    @Test
    void lostStageExpirationAckUsesOriginalReceiptNotTheExpirationWireTag() throws Exception {
        try (var f = new Fixture()) {
            var deadline = Instant.now().plusSeconds(30);
            f.service.transportFailure = Status.UNAVAILABLE;
            var stages = f.client.fileRegistryAuthority(ROUTE).stageImports();
            assertEquals(new Applied<>(2L, true), stages.expire(ACTOR, SPACE_ID, deadline, workflow(deadline)));
            var request = f.service.lastMutation;
            var body = request.getStageImport().getCanonicalOriginalBody().asReadOnlyByteBuffer();
            body.position(body.limit() - Long.BYTES - Short.BYTES - 16);
            assertEquals(-1L, body.getLong());
            assertEquals(0, body.getShort());
            assertEquals(SPACE_ID, new UUID(body.getLong(), body.getLong()));
            assertFalse(body.hasRemaining());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            assertEquals(request.getOperationId(), f.service.lastResolve.getOriginal().getOperationId());
        }
    }

    private enum Resolution { RECEIPT, MISSING, UNAVAILABLE, FOREIGN }

    private static final class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        final AtomicInteger mutations = new AtomicInteger();
        final AtomicInteger resolutions = new AtomicInteger();
        volatile boolean unavailable;
        volatile Status transportFailure;
        volatile Runnable afterRecord = () -> {};
        volatile FileRegistryStorageProfile existingProfile;
        volatile SourceFileSpaceOutcome fileOutcome;
        volatile SourceStorageProfileOutcome profileOutcome;
        volatile List<FileRegistryFileSpace> listedSpaces;
        volatile List<FileRegistryStorageProfile> listedProfiles;
        volatile Resolution resolution = Resolution.RECEIPT;
        volatile SourceAuthorityMutationReceipt recorded;
        volatile ResolveSourceAuthorityRequest lastResolve;
        volatile int mutationMode;
        volatile int readMode;
        volatile SourceAuthorityMutationRequest lastMutation;
        private final Instant fixed = Instant.now().minusSeconds(5);

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            mutations.incrementAndGet();
            lastMutation = request;
            var receipt = SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256())
                    .setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(2);
            if (mutationMode == 1) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.CONFLICT)).build());
                out.onCompleted();
                return;
            }
            if (request.hasFileSpace() && fileOutcome != null) {
                receipt.setFileSpace(fileOutcome);
            } else if (request.hasStorageProfile() && profileOutcome != null) {
                receipt.setStorageProfile(profileOutcome);
            } else if (request.hasStageImport()) {
                var digest = Sha256Digests.sha256();
                digest.update("PANGROVA-STAGE-IMPORT-V17\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                digest.update(request.getStageImport().getCanonicalOriginalBody().asReadOnlyByteBuffer());
                receipt.setStageImportSha256(ByteString.copyFrom(digest.digest()));
            } else if (request.hasFileSpace()) {
                var space = fileSpace();
                var outcome = SourceFileSpaceOutcome.newBuilder();
                if (mutationMode == 2) outcome.setAction(2).setChanged(false);
                else outcome.setAction(1).setChanged(true).setSpace(space);
                receipt.setFileSpace(outcome.build());
            } else if (request.hasStorageProfile()) {
                receipt.setStorageProfile(SourceStorageProfileOutcome.newBuilder().setAction(1)
                        .setChanged(existingProfile == null)
                        .setProfile(existingProfile == null ? profile() : existingProfile));
            }
            recorded = receipt.build();
            afterRecord.run();
            if (transportFailure != null) {
                out.onError(transportFailure.asRuntimeException());
                return;
            }
            var response = SourceAuthorityMutationResponse.newBuilder();
            if (unavailable) {
                response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE));
            } else {
                response.setReceipt(recorded);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            resolutions.incrementAndGet();
            lastResolve = request;
            var response = ResolveSourceAuthorityResponse.newBuilder();
            switch (resolution) {
                case RECEIPT -> response.setReceipt(recorded);
                case FOREIGN -> response.setReceipt(recorded.toBuilder().setOperationId(ByteString.EMPTY));
                case MISSING -> response.setMissing(SourceAuthorityMissing.newBuilder()
                        .setOperationId(recorded.getOperationId()).setIntentSha256(recorded.getIntentSha256())
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(1))
                        .setObservedAt(at(Instant.now().minusSeconds(1))));
                case UNAVAILABLE -> response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void readFileRegistry(ReadFileRegistryRequest request,
                StreamObserver<ReadFileRegistryResponse> out) {
            var response = ReadFileRegistryResponse.newBuilder();
            if (readMode == 3) {
                response.setRoute(request.getRoute().toBuilder().setDirectoryRevision(99).build());
            } else {
                response.setRoute(request.getRoute());
            }
            if (readMode == 1) {
                response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE));
                out.onNext(response.build());
                out.onCompleted();
                return;
            }
            var cut = FileRegistryCut.newBuilder()
                    .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1)
                            .setIndex(readMode == 4 ? 0 : 2))
                    .setObservedAt(at(readMode == 5 ? Instant.now().plusSeconds(20)
                            : Instant.now().minusSeconds(1)));
            if (request.hasRetainedStage()) {
                var sha = readMode == 9 ? ByteString.EMPTY : recorded.getStageImportSha256();
                response.setRetainedStage(org.pangrova.protocol.meta.v1.RetainedStageObservation.newBuilder()
                        .setCut(cut).setRequestSha256(sha).setLocator("locator").setProvider(1)
                        .setBackendSha256(sha).setObjectKey("managed/key").setVersionId("immutable")
                        .setSizeBytes(11).setContentSha256(ByteString.copyFrom(HexFormat.of().parseHex("0a".repeat(32))))
                        .setMimeType("image/png"));
            } else if (readMode == 2 || request.hasFileSpaceById()
                    && request.getFileSpaceById().getFileSpaceId().equals(
                    ByteString.copyFrom(uuidBytes(UUID.fromString("99999999-9999-4999-8999-999999999999"))))
                    || request.hasStorageProfileCurrent()
                    && request.getStorageProfileCurrent().getName().equals("absent")) {
                response.setMissing(FileRegistryMissing.newBuilder().setCut(cut));
            } else if (request.hasListFileSpaces()) {
                response.setFileSpaces(FileRegistryFileSpaceListObservation.newBuilder()
                        .addAllSpaces(listedSpaces == null ? List.of(fileSpace()) : listedSpaces).setCut(cut));
            } else if (request.hasStorageProfileRevision()) {
                response.setStorageProfile(FileRegistryStorageProfileObservation.newBuilder()
                        .setProfile(profile()).setCut(cut));
            } else if (request.hasListStorageProfiles()) {
                response.setStorageProfiles(FileRegistryStorageProfileListObservation.newBuilder()
                        .addAllProfiles(listedProfiles == null ? List.of(profile()) : listedProfiles).setCut(cut));
            } else if (request.hasStorageProfileCurrent()) {
                response.setStorageProfile(FileRegistryStorageProfileObservation.newBuilder()
                        .setProfile(profile()).setCut(cut));
            } else {
                response.setFileSpace(FileRegistryFileSpaceObservation.newBuilder()
                        .setSpace(fileSpace()).setCut(cut));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        private FileRegistryFileSpace fileSpace() {
            Instant now = fixed;
            var space = FileRegistryFileSpace.newBuilder()
                    .setFileSpaceId(ByteString.copyFrom(uuidBytes(SPACE_ID)))
                    .setSpaceType(2).setCatalog("lake").setSchema("raw").setName("events")
                    .setExternal(false).setStorageProfile("").setLocation("")
                    .setManagedRoot("managed/stages/" + SPACE_ID).setDirectoryEnabled(true)
                    .setComment("first").setOwner("writer")
                    .setCreatedAt(at(now)).setUpdatedAt(at(now));
            if (readMode == 6) space.setCreatedAt(at(now).toBuilder().setEpochSecond(Long.MAX_VALUE));
            if (readMode == 7) space.setUpdatedAt(at(now).toBuilder().setNano(1_000_000_000));
            return space.build();
        }

        private static FileRegistryStorageProfile profile() {
            return FileRegistryStorageProfile.newBuilder()
                    .setName("media").setStorageType(2).setBucket("bucket").setPrefix("prefix")
                    .setEndpoint("https://s3.example").setRegion("us-east-1")
                    .addOptions(FileRegistryStorageProfileOption.newBuilder()
                            .setKey("expected-bucket-owner").setValue("123456789012"))
                    .addOptions(FileRegistryStorageProfileOption.newBuilder()
                            .setKey("path-style-access").setValue("false"))
                    .setIncarnationId(ByteString.copyFrom(uuidBytes(PROFILE_INCARNATION)))
                    .setRevision(1).build();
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
            var clientIdentity = authority.issue("actor", "localhost", false);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).build().start();
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    new byte[]{1}, new byte[]{2}, authority.root(),
                    clientIdentity.certificateChain(), clientIdentity.privateKey(),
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
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509")
                    .generateCertificate(input).getEncoded());
        }
    }

    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(15));
    }

    private static AnchorInstant at(Instant time) {
        return AnchorInstant.newBuilder().setEpochSecond(time.getEpochSecond()).setNano(time.getNano()).build();
    }

    private static byte[] uuidBytes(UUID value) {
        return ByteBuffer.allocate(16)
                .putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }
}
