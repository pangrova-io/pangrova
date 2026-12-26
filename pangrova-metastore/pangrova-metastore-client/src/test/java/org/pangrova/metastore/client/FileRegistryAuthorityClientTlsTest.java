package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.FileSpaceSnapshot;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Refused;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.StorageProfileSnapshot;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.CoordinatorActor;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Create;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.CreateIfAbsent;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.FileSpaceAction;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.SpaceType;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.StorageProfile;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.StorageProfileAction;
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
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceFileSpaceOperationIntent;
import org.pangrova.protocol.meta.v1.SourceFileSpaceOutcome;
import org.pangrova.protocol.meta.v1.SourceStorageProfileOperationIntent;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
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
    private static final CoordinatorActor ACTOR = new CoordinatorActor(CERTIFICATE, 3, "coord", "inc");
    private static final String FILE_GOLDEN =
            "111111111111111111111111111111111111111111111111111111111111111100000000000000030005636f6f72640003696e63010200046c616b65000372617700066576656e747300000000000100056669727374000677726974657200";
    private static final String PROFILE_GOLDEN =
            "111111111111111111111111111111111111111111111111111111111111111100000000000000030005636f6f72640003696e630100056d656469610200066275636b65740006707265666978001268747470733a2f2f73332e6578616d706c65000975732d656173742d310002001565787065637465642d6275636b65742d6f776e6572000c3132333435363738393031320011706174682d7374796c652d616363657373000566616c7365";

    @Test
    void coordinatorCertificateRequiresAnExactNonzeroDigestAndIsPrivate() {
        for (int length : new int[]{31, 32, 33}) {
            byte[] invalid = new byte[length];
            if (length != 32) invalid[0] = 1;
            assertThrows(IllegalArgumentException.class, () -> new CoordinatorActor(invalid, 3, "coord", "inc"));
        }
        byte[] valid = new byte[32];
        valid[31] = 1;
        var actor = new CoordinatorActor(valid, 3, "coord", "inc");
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
    void fileSpaceAndProfileLifecycleUseAuthenticatedTlsAndExactReadback() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(60);
            var client = f.client.fileRegistryAuthority(ROUTE);
            @SuppressWarnings("unchecked")
            Applied<FileSpaceSnapshot> created = (Applied<FileSpaceSnapshot>) assertInstanceOf(Applied.class,
                    client.mutateFileSpace(ACTOR, new Create(SpaceType.STAGE, "lake", "raw", "events",
                            false, "", "", true, "first", "writer", false),
                            SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)));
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
            assertEquals(SourceFileRegistryIntentCodec.fileSpace(ACTOR,
                    new Create(SpaceType.STAGE, "lake", "raw", "events", false, "", "", true,
                            "first", "writer", false),
                    ByteString.copyFrom(f.service.lastMutation.getOperationId().toByteArray()), deadline)
                    .canonicalOriginalBody(), f.service.lastMutation.getFileSpace().getCanonicalOriginalBody());

            var byId = assertInstanceOf(Found.class, client.findFileSpaceById(SPACE_ID, deadline,
                    workflow(deadline)));
            assertEquals(space, byId.value());
            var byName = assertInstanceOf(Found.class, client.findFileSpaceByName(SpaceType.STAGE, "lake",
                    "raw", "events", deadline, workflow(deadline)));
            assertEquals(space, byName.value());
            var listed = assertInstanceOf(Found.class, client.listFileSpaces(SpaceType.STAGE, "lake", "raw",
                    deadline, workflow(deadline)));
            assertEquals(List.of(space), listed.value());
            var missing = assertInstanceOf(Missing.class, client.findFileSpaceById(
                    UUID.fromString("99999999-9999-4999-8999-999999999999"), deadline, workflow(deadline)));

            var profile = new SourceFileRegistryIntentCodec.StorageProfile("media", StorageType.S3, "bucket",
                    "prefix", "https://s3.example", "us-east-1", Map.of("expected-bucket-owner",
                    "123456789012", "path-style-access", "false"));
            @SuppressWarnings("unchecked")
            Applied<StorageProfileSnapshot> stored = (Applied<StorageProfileSnapshot>) assertInstanceOf(
                    Applied.class, client.mutateStorageProfile(ACTOR, new CreateIfAbsent(profile),
                            SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow(deadline)));
            assertTrue(stored.changed());
            StorageProfileSnapshot snapshot = stored.value();
            assertEquals("media", snapshot.name());
            assertEquals(StorageType.S3, snapshot.storageType());
            assertEquals(PROFILE_INCARNATION, snapshot.incarnationId());
            assertEquals(1, snapshot.revision());
            assertEquals(Map.of("expected-bucket-owner", "123456789012", "path-style-access", "false"),
                    snapshot.options());
            assertTrue(f.service.lastMutation.hasStorageProfile());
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

    private static final class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        volatile int mutationMode;
        volatile int readMode;
        volatile SourceAuthorityMutationRequest lastMutation;
        private final Instant fixed = Instant.now().minusSeconds(5);

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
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
            if (request.hasFileSpace()) {
                var space = fileSpace();
                var outcome = SourceFileSpaceOutcome.newBuilder();
                if (mutationMode == 2) outcome.setAction(2).setChanged(false);
                else outcome.setAction(1).setChanged(true).setSpace(space);
                receipt.setFileSpace(outcome.build());
            } else if (request.hasStorageProfile()) {
                receipt.setStorageProfile(SourceStorageProfileOutcome.newBuilder().setAction(1)
                        .setChanged(true).setProfile(profile()));
            }
            out.onNext(SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build());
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
            if (readMode == 2 || request.hasFileSpaceById()
                    && request.getFileSpaceById().getFileSpaceId().equals(
                    ByteString.copyFrom(uuidBytes(UUID.fromString("99999999-9999-4999-8999-999999999999"))))
                    || request.hasStorageProfileCurrent()
                    && request.getStorageProfileCurrent().getName().equals("absent")) {
                response.setMissing(FileRegistryMissing.newBuilder().setCut(cut));
            } else if (request.hasListFileSpaces()) {
                response.setFileSpaces(FileRegistryFileSpaceListObservation.newBuilder()
                        .addSpaces(fileSpace()).setCut(cut));
            } else if (request.hasStorageProfileRevision()) {
                response.setStorageProfile(FileRegistryStorageProfileObservation.newBuilder()
                        .setProfile(profile()).setCut(cut));
            } else if (request.hasListStorageProfiles()) {
                response.setStorageProfiles(FileRegistryStorageProfileListObservation.newBuilder()
                        .addProfiles(profile()).setCut(cut));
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
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(),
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
