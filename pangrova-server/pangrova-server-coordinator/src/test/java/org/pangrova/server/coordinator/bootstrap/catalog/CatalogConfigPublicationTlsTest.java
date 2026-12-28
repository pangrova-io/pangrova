package org.pangrova.server.coordinator.bootstrap.catalog;

import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.ProviderActor;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CatalogConfigTransferObservation;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;
import org.pangrova.protocol.meta.v1.CurrentSourceActorObservation;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadCatalogConfigTransferRequest;
import org.pangrova.protocol.meta.v1.ReadCatalogConfigTransferResponse;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceCatalogChangedOutcome;
import org.pangrova.protocol.meta.v1.SourceCatalogConfigProgressOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Production publication and SDK over mTLS with a test authority and create-only local object versions. */
final class CatalogConfigPublicationTlsTest {
    private static final ReadRoute SOURCE = ReadRoute.newBuilder()
            .setClusterIncarnation(ByteString.copyFrom(new byte[]{1})).setGroupId(ByteString.copyFrom(new byte[]{2}))
            .setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1"))
            .setOwnerEpoch(1).setDirectoryRevision(1).setAuthorityEpoch(1).build();
    private static final ObjectLocation LOCATION = ObjectLocation.forRoot("configs", StorageType.S3,
            "s3://bucket/private/catalog-config", "https://fixture.invalid", "region", Map.of(), Map.of());
    private static final CatalogConfigProviderPolicy POLICY =
            CatalogConfigProviderPolicy.fromConfiguredLocation(LOCATION);
    private static final String SUBJECT = "21".repeat(32);
    private static final String PREVIOUS = "22".repeat(32);
    private static final ByteString ACCEPTANCE = bytes("23".repeat(32));
    private static final ByteString TRANSFER = bytes("24".repeat(32));
    private static final Context.Key<String> LEAF = Context.key("catalog-writer-leaf");
    private static final Duration LIMIT = Duration.ofSeconds(5);
    @TempDir Path temporary;

    @Test
    void onlyOriginalStartMayStoreAndReadBackTheCanonicalDescriptor() throws Exception {
        try (var fixture = new Fixture()) {
            var attempt = fixture.attempt(Reply.ORIGINAL);
            attempt.alter(fixture.coordinator, fixture.provider);
            assertThat(attempt.calls).containsExactly("SUBJECT", "ACTOR", "RESERVE", "START", "PUT", "ACK",
                    "READ", "HEAD", "RANGE", "VERIFY", "SAVE");
            var next = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                    Map.of("warehouse", "s3://bucket/lake", "option", "new"), "original", Set.of("tenant"),
                    attempt.current.incarnationId(), 2);
            assertThat(Files.readAllBytes(attempt.file)).isEqualTo(CatalogDescriptorMaterializer.encode(next));
            assertThat(attempt.original.draft().configurationFingerprint())
                    .isEqualTo(CatalogDescriptorMaterializer.fingerprint(next));
            assertThat(attempt.original.expectedPrevious()).contains(PREVIOUS);
            // Only the catalog journal may advance the local baseline.
            assertThat(attempt.installed.getCatalogDescriptor("lake")).contains(attempt.current);
        }
    }

    @Test
    void replayUnknownAckForeignVersionAndWrongChannelsCannotPublish() throws Exception {
        try (var fixture = new Fixture()) {
            var wrongActor = fixture.attempt(Reply.ORIGINAL);
            assertThatThrownBy(() -> wrongActor.alter(fixture.coordinator, fixture.coordinator))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class);
            assertThat(wrongActor.calls).containsExactly("SUBJECT");
            var wrongOwner = fixture.attempt(Reply.ORIGINAL);
            assertThatThrownBy(() -> wrongOwner.alter(fixture.provider, fixture.provider))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class);
            assertThat(wrongOwner.calls).containsExactly("SUBJECT", "ACTOR");
            var entered = fixture.attempt(Reply.PREVIOUS_START);
            assertThatThrownBy(() -> entered.alter(fixture.coordinator, fixture.provider))
                    .isInstanceOf(IOException.class).hasMessageContaining("new durable START");
            assertThat(entered.calls).containsExactly("SUBJECT", "ACTOR", "RESERVE", "START");
            var unknown = fixture.attempt(Reply.UNKNOWN_ACK);
            assertThatThrownBy(() -> unknown.alter(fixture.coordinator, fixture.provider))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class);
            assertThat(unknown.calls).containsExactly("SUBJECT", "ACTOR", "RESERVE", "START", "PUT", "ACK");
            assertThat(Files.size(unknown.file)).isEqualTo(unknown.version.sizeBytes());
            for (var reply : List.of(Reply.WRONG_VERSION, Reply.WRONG_REVISION)) {
                var mismatch = fixture.attempt(reply);
                assertThatThrownBy(() -> mismatch.alter(fixture.coordinator, fixture.provider))
                        .isInstanceOf(IOException.class).hasMessageContaining("exact committed ACK");
                assertThat(mismatch.calls).containsExactly("SUBJECT", "ACTOR", "RESERVE", "START", "PUT", "ACK",
                        "READ");
            }
        }
    }

    @Test
    void staleCommitmentProviderChangesAndCorruptReadbackNeverReachSave() throws Exception {
        try (var fixture = new Fixture()) {
            var stale = fixture.attempt(Reply.ORIGINAL);
            assertThatThrownBy(() -> stale.alter(fixture.coordinator, fixture.provider,
                    "44".repeat(32), Map.of("option", "new")))
                    .isInstanceOf(CatalogBackendException.class).hasMessageContaining("approved revision");
            assertThatThrownBy(() -> stale.alter(fixture.coordinator, fixture.provider,
                    PREVIOUS, Map.of("Connector", "iceberg")))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("non-provider properties");
            assertThat(stale.calls).isEmpty();
            var corrupt = fixture.attempt(Reply.CORRUPT_READ);
            assertThatThrownBy(() -> corrupt.alter(fixture.coordinator, fixture.provider))
                    .isInstanceOf(IOException.class).hasMessageContaining("exact acknowledged content");
            assertThat(corrupt.calls).containsExactly("SUBJECT", "ACTOR", "RESERVE", "START", "PUT", "ACK",
                    "READ", "HEAD", "RANGE");
        }
    }

    private enum Reply { ORIGINAL, PREVIOUS_START, UNKNOWN_ACK, WRONG_VERSION, WRONG_REVISION, CORRUPT_READ }

    private static final class Attempt {
        final List<String> calls = new CopyOnWriteArrayList<>();
        final CatalogDescriptor current = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance",
                CatalogState.ACTIVE, Map.of("warehouse", "s3://bucket/lake"), "original", Set.of("tenant"));
        final MetaCatalogDeploymentProjection installed = new MetaCatalogDeploymentProjection();
        final DdlOwner owner;
        final ProviderActor actor;
        final Reply reply;
        final Path file;
        volatile DraftIntent original;
        volatile ExactObjectRevision version;
        volatile int stage;

        Attempt(Reply reply, String coordinator, String provider, Path file) {
            this.reply = reply;
            this.file = file;
            this.actor = new ProviderActor(provider, 7);
            owner = new DdlOwner(new ExecutionAnchor("alter-lake", "coord", "inc", 3, Instant.now().minusSeconds(1),
                    Instant.now().plusSeconds(60)), coordinator, 4);
            var entry = new MetaCatalogDeploymentProjection.Entry(current, PREVIOUS);
            assertThat(installed.prepare(List.of(entry), 2).publish()).isTrue();
        }

        void alter(SourceCatalogAuthorityClient coordinator, SourceCatalogAuthorityClient provider) throws IOException {
            alter(coordinator, provider, PREVIOUS, Map.of("option", "new"));
        }

        void alter(SourceCatalogAuthorityClient coordinator, SourceCatalogAuthorityClient provider,
                String previous, Map<String, String> properties) throws IOException {
            var qualification = CoordinatorCatalogConfigPolicy.newBuilder()
                    .setProvider(CoordinatorCatalogConfigPolicy.Provider.S3)
                    .setKeyPrefix(POLICY.keyPrefix()).setScopeSha256(bytes(POLICY.scopeSha256()))
                    .setProviderPolicySha256(bytes(POLICY.commitment())).setAcceptanceSha256(ACCEPTANCE).build();
            var publication = new CatalogConfigPublication(LOCATION, store(), qualification);
            var end = MetaCallDeadline.absoluteAfter(LIMIT);
            var request = new CatalogConfigPublication.Request("tenant", "alice", owner, end,
                    MetaCallDeadline.start(end, LIMIT), draft -> {
                        assertThat(draft.owner()).isEqualTo(owner);
                        assertThat(draft.tenant()).isEqualTo("tenant");
                        assertThat(draft.principal()).isEqualTo("alice");
                        calls.add("SUBJECT");
                        original = draft;
                        return SUBJECT;
                    });
            publication.alter(installed, "lake", previous, properties, request, coordinator, provider);
        }

        ObjectStoreAccessor store() {
            return (ObjectStoreAccessor) Proxy.newProxyInstance(ObjectStoreAccessor.class.getClassLoader(),
                    new Class<?>[]{ObjectStoreAccessor.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "storageType" -> StorageType.S3;
                        case "supportsReservedPut", "supportsExactVersionReads" -> true;
                        case "requireReservedPutTarget" -> LOCATION.exactTarget((String) args[1], (Long) args[2]);
                        case "putReservedRevision" -> {
                            calls.add("PUT");
                            byte[] content = ((InputStream) args[2]).readAllBytes();
                            assertThat((long) content.length).isEqualTo(args[3]);
                            var target = LOCATION.exactTarget((String) args[1], content.length);
                            assertThat(target).isEqualTo(original.draft().target().target());
                            assertThat(Sha256Digests.sha256Hex(content))
                                    .isEqualTo(original.draft().target().contentSha256());
                            Files.write(file, content, StandardOpenOption.CREATE_NEW, StandardOpenOption.SYNC);
                            version = target.acknowledged(file.getFileName().toString());
                            yield version;
                        }
                        case "statReservedRevision" -> {
                            calls.add("HEAD");
                            yield new FileStat(LOCATION.requireRevisionPath(StorageType.S3, version),
                                    Files.size(file), Instant.now(), null, null, version.versionId(), null,
                                    version.versionId());
                        }
                        case "openRevisionRange" -> {
                            calls.add("RANGE");
                            var content = Files.readAllBytes(file);
                            if (reply == Reply.CORRUPT_READ) content[content.length - 1] ^= 1;
                            yield new ExactObjectReadStream(new ByteArrayInputStream(content), () -> {}, content.length);
                        }
                        default -> throw new AssertionError("Unexpected catalog operation " + method.getName());
                    });
        }

        SourceCatalogIntentCodec.CatalogAction action(int tag) {
            var draft = original.draft();
            return switch (tag) {
                case 1 -> new SourceCatalogIntentCodec.Reserve();
                case 2 -> new SourceCatalogIntentCodec.Start(actor);
                case 3 -> new SourceCatalogIntentCodec.Ack(actor, SourceCatalogIntentCodec.startSha256(original, actor),
                        new TransferObject(version, draft.target().contentSha256()));
                case 4 -> new SourceCatalogIntentCodec.Verify(actor,
                        SourceCatalogIntentCodec.startSha256(original, actor),
                        new TransferObject(version, draft.target().contentSha256()), draft.projection(),
                        draft.configurationFingerprint());
                case 5 -> new SourceCatalogIntentCodec.Save();
                default -> throw new AssertionError("Unexpected catalog mutation");
            };
        }

        boolean matches(SourceAuthorityMutationRequest request, int tag) {
            var expected = SourceCatalogIntentCodec.encodeIntent(original, SUBJECT, action(tag),
                    MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()));
            return request.getRoute().equals(SOURCE) && request.hasCatalog()
                    && expected.canonicalOriginalBody().equals(request.getCatalog().getCanonicalOriginalBody())
                    && expected.operationId().equals(request.getOperationId())
                    && expected.intentSha256().equals(request.getIntentSha256());
        }

        // Fixed ASCII S3 fixture for the server's compact target and versioned-reference fields.
        ByteString reference(boolean acknowledged) throws IOException {
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                out.writeByte(1);
                out.write(HexFormat.of().parseHex(version.scopeSha256()));
                out.writeUTF(version.objectKey());
                if (acknowledged) out.writeUTF(reply == Reply.WRONG_VERSION ? "foreign" : version.versionId());
                out.writeLong(version.sizeBytes());
                out.write(HexFormat.of().parseHex(original.draft().target().contentSha256()));
            }
            return ByteString.copyFrom(bytes.toByteArray());
        }
    }

    private static final class Authority extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        volatile Attempt attempt;

        @Override public void readCurrentSourceActor(ReadCurrentSourceActorRequest request,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            var active = attempt;
            if (!active.actor.certificate().equals(LEAF.get())
                    || request.getExpectedRole() != RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_CATALOG_CONFIG_PROVIDER) {
                out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            active.calls.add("ACTOR");
            var proof = CurrentSourceActorObservation.newBuilder().setRoute(request.getRoute())
                    .setRootRoute(request.getRoute().toBuilder().setScopeId(ByteString.copyFromUtf8(
                            "system/root-directory/v1")))
                    .setRegistryRoute(request.getRoute()).setApplied(log(9))
                    .setObservedAt(MetaWireCodec.encodeInstant(Instant.now()))
                    .setExpiresAt(request.getAbsoluteDeadline())
                    .setRole(request.getExpectedRole()).setCertificateSha256(bytes(active.actor.certificate()))
                    .setEnrollmentRevision(active.actor.enrollmentRevision())
                    .setEnrollmentSha256(bytes("25".repeat(32))).setPermanentProcessSha256(bytes("26".repeat(32)));
            out.onNext(ReadCurrentSourceActorResponse.newBuilder().setObservation(proof).build());
            out.onCompleted();
        }

        @Override public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            var active = attempt;
            int tag = active.stage + 1;
            String required = tag == 1 || tag == 5 ? active.owner.coordinatorCertificate() : active.actor.certificate();
            if (!required.equals(LEAF.get()) || !active.matches(request, tag)) {
                out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            active.stage = tag;
            active.calls.add(List.of("RESERVE", "START", "ACK", "VERIFY", "SAVE").get(tag - 1));
            if (tag == 3 && active.reply == Reply.UNKNOWN_ACK) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            var receipt = SourceAuthorityMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(10 + 2L * tag);
            if (tag == 5) {
                receipt.setCatalogChanged(SourceCatalogChangedOutcome.newBuilder()
                        .setRevision(active.original.draft().projection().revision())
                        .setDescriptorSha256(bytes("27".repeat(32))));
            } else {
                receipt.setCatalogConfigProgress(SourceCatalogConfigProgressOutcome.newBuilder()
                        .setAction(tag).setPhase(tag).setTransferSha256(TRANSFER));
            }
            var response = SourceAuthorityMutationResponse.newBuilder();
            if (tag == 2 && active.reply != Reply.PREVIOUS_START) {
                response.setEntered(SourceAuthorityEntered.newBuilder()
                        .setKind(SourceAuthorityEntered.Kind.CATALOG_CONFIG).setReceipt(receipt));
            } else {
                response.setReceipt(receipt);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override public void readCatalogConfigTransfer(ReadCatalogConfigTransferRequest request,
                StreamObserver<ReadCatalogConfigTransferResponse> out) {
            var active = attempt;
            if (active.stage != 3 || !active.actor.certificate().equals(LEAF.get())
                    || !active.matches(request.getOriginal(), 2)) {
                out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            active.calls.add("READ");
            try {
                var observation = CatalogConfigTransferObservation.newBuilder()
                        .setRoute(request.getOriginal().getRoute()).setApplied(log(19))
                        .setCellRevision(active.reply == Reply.WRONG_REVISION ? 15 : 16)
                        .setObservedAt(MetaWireCodec.encodeInstant(Instant.now()))
                        .setPurpose(request.getPurpose()).setPhase(3).setTransferSha256(TRANSFER)
                        .setOriginalStartCertificateSha256(bytes(active.actor.certificate()))
                        .setOriginalStartEnrollmentRevision(active.actor.enrollmentRevision())
                        .setOriginalStartSha256(bytes(
                                SourceCatalogIntentCodec.startSha256(active.original, active.actor)))
                        .setCanonicalImmutableTarget(active.reference(false))
                        .setCanonicalAcknowledgedRef(active.reference(true))
                        .setProviderPolicySha256(bytes(POLICY.commitment())).setProviderAcceptanceSha256(ACCEPTANCE);
                out.onNext(ReadCatalogConfigTransferResponse.newBuilder().setObservation(observation).build());
                out.onCompleted();
            } catch (IOException failure) {
                out.onError(Status.INTERNAL.withCause(failure).asRuntimeException());
            }
        }
    }

    private static final class PeerLeaf implements ServerInterceptor {
        @Override public <Q, S> ServerCall.Listener<Q> interceptCall(ServerCall<Q, S> call, Metadata headers,
                ServerCallHandler<Q, S> next) {
            var session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            try {
                var leaf = session.getPeerCertificates()[0];
                String digest = Sha256Digests.sha256Hex(leaf.getEncoded());
                return Contexts.interceptCall(Context.current().withValue(LEAF, digest), call, headers, next);
            } catch (java.security.cert.CertificateEncodingException | javax.net.ssl.SSLPeerUnverifiedException error) {
                call.close(Status.UNAUTHENTICATED.withCause(error), new Metadata());
                return new ServerCall.Listener<>() {};
            }
        }
    }

    private final class Fixture implements AutoCloseable {
        final Authority authority = new Authority();
        final TestTlsAuthority tls;
        final io.grpc.Server server;
        final MetaClient ownerChannel;
        final MetaClient providerChannel;
        final SourceCatalogAuthorityClient coordinator;
        final SourceCatalogAuthorityClient provider;
        final String ownerLeaf;
        final String providerLeaf;

        Fixture() throws Exception {
            tls = new TestTlsAuthority(temporary);
            var serverIdentity = tls.issue("meta", "localhost", false);
            var owner = tls.issue("coordinator", "localhost", false);
            var writer = tls.issue("catalog-config-provider", "localhost", false);
            ownerLeaf = fingerprint(owner.certificateChain());
            providerLeaf = fingerprint(writer.certificateChain());
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(tls.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).intercept(new PeerLeaf()).addService(authority).build().start();
            String pin = fingerprint(serverIdentity.certificateChain());
            ownerChannel = channel(owner, pin);
            providerChannel = channel(writer, pin);
            coordinator = SelectedMetaScope.bind(ownerChannel, SOURCE).sourceCatalogAuthority();
            provider = SelectedMetaScope.bind(providerChannel, SOURCE).sourceCatalogAuthority();
        }

        private MetaClient channel(TestTlsAuthority.Identity identity, String pin) {
            return new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    new byte[]{1}, new byte[]{2},
                    tls.root(), identity.certificateChain(), identity.privateKey(), pin));
        }

        Attempt attempt(Reply reply) throws IOException {
            var selected = new Attempt(reply, ownerLeaf, providerLeaf,
                    Files.createTempDirectory(temporary, "catalog-").resolve("version-1"));
            authority.attempt = selected;
            return selected;
        }

        @Override public void close() throws Exception {
            providerChannel.close();
            ownerChannel.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            tls.close();
        }
    }

    private static String fingerprint(Path chain) throws Exception {
        try (var input = Files.newInputStream(chain)) {
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256Hex(leaf.getEncoded());
        }
    }

    private static ByteString bytes(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }

    private static RaftLogId log(long revision) {
        return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(revision).build();
    }
}
