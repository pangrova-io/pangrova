package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRootGroupStatusRequest;
import org.pangrova.protocol.meta.v1.ReadRootGroupStatusResponse;
import org.pangrova.protocol.meta.v1.ResolveRootGroupRequest;
import org.pangrova.protocol.meta.v1.ResolveRootGroupResponse;
import org.pangrova.protocol.meta.v1.RootGroupKnownAbsent;
import org.pangrova.protocol.meta.v1.RootGroupMutationReceipt;
import org.pangrova.protocol.meta.v1.RootGroupMutationRequest;
import org.pangrova.protocol.meta.v1.RootGroupMutationResponse;
import org.pangrova.protocol.meta.v1.RootGroupObservation;
import org.pangrova.protocol.meta.v1.RootGroupPending;
import org.pangrova.protocol.meta.v1.RootGroupProvisionServiceGrpc;
import org.pangrova.protocol.meta.v1.RootRecoveryOperationMissing;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailable;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Canonical root-group intent binding and response validation over an in-process gRPC transport. */
final class RootGroupProvisionClientTest {
    private static final byte[] CLUSTER = "cluster".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ROOT_GROUP = "root".getBytes(StandardCharsets.UTF_8);
    private static final byte[] SCOPE = "system/root-directory/v1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] TARGET_GROUP = "target-group".getBytes(StandardCharsets.UTF_8);
    private static final byte[] OPERATION = "op-root-group".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CERTIFICATE = filled(32, (byte) 3);
    private static final MetaRoute ROOT_ROUTE =
            new MetaRoute(CLUSTER, ROOT_GROUP, SCOPE, 1, 1, 1);

    @Test
    void provisionMutateResolveAndReadUseTheExactCanonicalIntent() throws Exception {
        try (var fixture = new Fixture()) {
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            Instant deadline = now.plusSeconds(60);
            var intent = provisionIntent(ROOT_ROUTE, OPERATION, CERTIFICATE, 11, deadline,
                    now.minusSeconds(60), now.plusSeconds(600));
            var intentSha = ByteString.copyFrom(sha256(intent.bytes()));
            var manifestSha = ByteString.copyFrom(sha256(intent.manifest()));
            var created = log(5);
            fixture.service.mutation = RootGroupMutationResponse.newBuilder()
                    .setReceipt(RootGroupMutationReceipt.newBuilder()
                            .setOperationId(ByteString.copyFrom(OPERATION))
                            .setIntentSha256(intentSha)
                            .setOriginalDeadline(wireInstant(deadline))
                            .setGroupId(ByteString.copyFrom(TARGET_GROUP))
                            .setCreated(created).setChanged(created)
                            .setCommitmentSha256(manifestSha)
                            .setOutcome(RootGroupMutationReceipt.Outcome.PROVISIONED))
                    .build();
            var client = new RootGroupProvisionClient(fixture.channel, ROOT_ROUTE,
                    ByteString.copyFrom(CERTIFICATE));
            var mutated = client.mutate(ByteString.copyFrom(intent.bytes()));
            assertEquals(RootGroupMutationReceipt.Outcome.PROVISIONED, mutated.getReceipt().getOutcome());
            var sent = fixture.service.lastMutation;
            assertEquals(MetaWireCodec.encodeRoute(ROOT_ROUTE), sent.getRootRoute());
            assertEquals(ByteString.copyFrom(OPERATION), sent.getOperationId());
            assertEquals(ByteString.copyFrom(CERTIFICATE), sent.getOriginalAdminCertificateSha256());
            assertEquals(11, sent.getOriginalAdminEnrollmentRevision());
            assertEquals(wireInstant(deadline), sent.getAbsoluteDeadline());
            assertEquals(intentSha, sent.getIntentSha256());
            assertArrayEquals(intent.signedAction(), sent.getProvision().getSignedCanonicalManifest().toByteArray());

            fixture.service.resolution = ResolveRootGroupResponse.newBuilder()
                    .setMissing(RootRecoveryOperationMissing.newBuilder()
                            .setOperationId(ByteString.copyFrom(OPERATION)).setIntentSha256(intentSha)
                            .setApplied(log(6)))
                    .build();
            var resolved = client.resolve(ByteString.copyFrom(intent.bytes()), now.plusSeconds(30));
            assertEquals(6, resolved.getMissing().getApplied().getIndex());
            assertEquals(sent, fixture.service.lastResolve.getOriginal());

            var pending = RootGroupPending.newBuilder().setCreated(created).setChanged(created)
                    .setManifestSha256(manifestSha).setAuthorizationSha256(manifestSha)
                    .setExpiresAt(wireInstant(deadline)).build();
            fixture.service.status = ReadRootGroupStatusResponse.newBuilder()
                    .setObservation(RootGroupObservation.newBuilder()
                            .setGroupId(ByteString.copyFrom(TARGET_GROUP)).setApplied(log(7))
                            .setObservedAt(wireInstant(now)).setPending(pending))
                    .build();
            var status = client.readStatus(ByteString.copyFrom(intent.bytes()), now.plusSeconds(30));
            assertEquals(ByteString.copyFrom(TARGET_GROUP), status.getObservation().getGroupId());
            assertEquals(MetaWireCodec.encodeRoute(ROOT_ROUTE), fixture.service.lastStatus.getRootRoute());
            assertEquals(ByteString.copyFrom(TARGET_GROUP), fixture.service.lastStatus.getGroupId());

            fixture.service.status = ReadRootGroupStatusResponse.newBuilder()
                    .setObservation(RootGroupObservation.newBuilder()
                            .setGroupId(ByteString.copyFrom(TARGET_GROUP)).setApplied(log(7))
                            .setObservedAt(wireInstant(now.plusSeconds(30)))
                            .setAbsent(RootGroupKnownAbsent.getDefaultInstance()))
                    .build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readStatus(ByteString.copyFrom(intent.bytes()), now.plusSeconds(30)))
                    .getStatus().getCode());
        }
    }

    @Test
    void refreshUsesCanonicalRefreshBytesAndRejectsForeignBindingOrUnknownReasons() throws Exception {
        try (var fixture = new Fixture()) {
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            Instant deadline = now.plusSeconds(60);
            var intent = refreshIntent(ROOT_ROUTE, OPERATION, CERTIFICATE, 11, deadline,
                    now.minusSeconds(60), now.plusSeconds(600));
            var intentSha = ByteString.copyFrom(sha256(intent.bytes()));
            var refreshSha = ByteString.copyFrom(sha256(intent.refresh()));
            var created = log(5);
            fixture.service.mutation = RootGroupMutationResponse.newBuilder()
                    .setReceipt(RootGroupMutationReceipt.newBuilder()
                            .setOperationId(ByteString.copyFrom(OPERATION)).setIntentSha256(intentSha)
                            .setOriginalDeadline(wireInstant(deadline))
                            .setGroupId(ByteString.copyFrom(TARGET_GROUP))
                            .setCreated(created).setChanged(log(8)).setCommitmentSha256(refreshSha)
                            .setOutcome(RootGroupMutationReceipt.Outcome.REFRESHED))
                    .build();
            var client = new RootGroupProvisionClient(fixture.channel, ROOT_ROUTE,
                    ByteString.copyFrom(CERTIFICATE));
            var mutated = client.mutate(ByteString.copyFrom(intent.bytes()));
            assertEquals(RootGroupMutationReceipt.Outcome.REFRESHED, mutated.getReceipt().getOutcome());
            assertArrayEquals(intent.signedAction(), fixture.service.lastMutation.getRefresh()
                    .getSignedCanonicalRefresh().toByteArray());
            assertEquals(ByteString.copyFrom(TARGET_GROUP),
                    fixture.service.lastMutation.getRefresh().getGroupId());

            int calls = fixture.service.mutationCalls.get();
            var foreign = new RootGroupProvisionClient(fixture.channel, ROOT_ROUTE,
                    ByteString.copyFrom(filled(32, (byte) 9)));
            assertThrows(IllegalArgumentException.class,
                    () -> foreign.mutate(ByteString.copyFrom(intent.bytes())));
            var otherRoute = new MetaRoute(CLUSTER, ROOT_GROUP, SCOPE, 1, 2, 1);
            var wrongRoute = new RootGroupProvisionClient(fixture.channel, otherRoute,
                    ByteString.copyFrom(CERTIFICATE));
            assertThrows(IllegalArgumentException.class,
                    () -> wrongRoute.mutate(ByteString.copyFrom(intent.bytes())));
            assertEquals(calls, fixture.service.mutationCalls.get());

            fixture.service.mutation = RootGroupMutationResponse.newBuilder()
                    .setUnavailable(RootRecoveryUnavailable.newBuilder().setReasonValue(99)).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(ByteString.copyFrom(intent.bytes()))).getStatus().getCode());
            fixture.service.mutation = RootGroupMutationResponse.newBuilder()
                    .setUnavailable(RootRecoveryUnavailable.newBuilder()
                            .setReason(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_NO_QUORUM))
                    .build();
            assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_NO_QUORUM,
                    client.mutate(ByteString.copyFrom(intent.bytes())).getUnavailable().getReason());
            assertTrue(fixture.service.mutationCalls.get() >= calls + 2);
        }
    }

    @Test
    void absentRootGroupStatusIsAcceptedEvenAfterOriginalIntentDeadline() throws Exception {
        try (var fixture = new Fixture()) {
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            var intent = provisionIntent(ROOT_ROUTE, OPERATION, CERTIFICATE, 11, now.minusSeconds(10),
                    now.minusSeconds(60), now.plusSeconds(600));
            fixture.service.status = ReadRootGroupStatusResponse.newBuilder()
                    .setObservation(RootGroupObservation.newBuilder()
                            .setGroupId(ByteString.copyFrom(TARGET_GROUP)).setApplied(log(7))
                            .setObservedAt(wireInstant(now))
                            .setAbsent(RootGroupKnownAbsent.getDefaultInstance()))
                    .build();
            var client = new RootGroupProvisionClient(fixture.channel, ROOT_ROUTE,
                    ByteString.copyFrom(CERTIFICATE));
            var status = client.readStatus(ByteString.copyFrom(intent.bytes()), now.plusSeconds(30));
            assertTrue(status.getObservation().hasAbsent());
            assertFalse(fixture.service.lastStatus.getRootRoute().getGroupId().isEmpty());
        }
    }

    private static final class Fixture implements AutoCloseable {
        final Service service = new Service();
        final ManagedChannel channel;
        final Server server;

        Fixture() throws Exception {
            String name = "root-group-" + UUID.randomUUID();
            server = InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start();
            channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        }

        @Override
        public void close() throws Exception {
            channel.shutdownNow();
            server.shutdownNow();
            channel.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
            server.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    private static final class Service extends RootGroupProvisionServiceGrpc.RootGroupProvisionServiceImplBase {
        final AtomicInteger mutationCalls = new AtomicInteger();
        volatile RootGroupMutationRequest lastMutation;
        volatile ResolveRootGroupRequest lastResolve;
        volatile ReadRootGroupStatusRequest lastStatus;
        volatile RootGroupMutationResponse mutation = RootGroupMutationResponse.getDefaultInstance();
        volatile ResolveRootGroupResponse resolution = ResolveRootGroupResponse.getDefaultInstance();
        volatile ReadRootGroupStatusResponse status = ReadRootGroupStatusResponse.getDefaultInstance();

        @Override
        public void mutateRootGroup(RootGroupMutationRequest request,
                StreamObserver<RootGroupMutationResponse> observer) {
            mutationCalls.incrementAndGet();
            lastMutation = request;
            observer.onNext(mutation);
            observer.onCompleted();
        }

        @Override
        public void resolveRootGroup(ResolveRootGroupRequest request,
                StreamObserver<ResolveRootGroupResponse> observer) {
            lastResolve = request;
            observer.onNext(resolution);
            observer.onCompleted();
        }

        @Override
        public void readRootGroupStatus(ReadRootGroupStatusRequest request,
                StreamObserver<ReadRootGroupStatusResponse> observer) {
            lastStatus = request;
            observer.onNext(status);
            observer.onCompleted();
        }
    }

    private record BuiltIntent(byte[] bytes, byte[] signedAction, byte[] manifest, byte[] refresh) {}

    private static BuiltIntent provisionIntent(MetaRoute route, byte[] operation, byte[] certificate,
            long revision, Instant deadline, Instant notBefore, Instant expires) throws Exception {
        byte[] body = body(route);
        byte[] manifest = manifest(operation, route, body, notBefore, expires);
        byte[] signed = concat(frame32(manifest), filled(32, (byte) 5), filled(64, (byte) 7));
        return new BuiltIntent(intent(operation, certificate, revision, deadline, 1, signed), signed,
                manifest, null);
    }

    private static BuiltIntent refreshIntent(MetaRoute route, byte[] operation, byte[] certificate,
            long revision, Instant deadline, Instant notBefore, Instant expires) throws Exception {
        byte[] refresh = refresh(route, notBefore, expires);
        byte[] signed = concat(frame32(refresh), filled(32, (byte) 5), filled(64, (byte) 7));
        byte[] action = concat(frame16(TARGET_GROUP), signed);
        return new BuiltIntent(intent(operation, certificate, revision, deadline, 2, action), signed,
                null, refresh);
    }

    private static byte[] intent(byte[] operation, byte[] certificate, long revision, Instant deadline,
            int actionTag, byte[] action) throws Exception {
        byte[] prefix = "PANGROVA-META-ROOT-GROUP-INTENT-V1\0".getBytes(StandardCharsets.US_ASCII);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream stream = new DataOutputStream(out);
        stream.write(prefix);
        stream.write(frame16(operation));
        stream.write(certificate);
        stream.writeLong(revision);
        writeInstant(stream, deadline);
        stream.writeByte(actionTag);
        stream.write(action);
        stream.flush();
        return out.toByteArray();
    }

    private static byte[] body(MetaRoute route) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream stream = new DataOutputStream(out);
        stream.write("PANGROVA-META-NONROOT-BOOTSTRAP-BODY-V1\0".getBytes(StandardCharsets.US_ASCII));
        writeRoute(stream, route);
        stream.write(frame16(TARGET_GROUP));
        stream.write(filled(32, (byte) 1));
        stream.write(filled(32, (byte) 2));
        for (int index = 0; index < 5; index++) stream.writeLong(index + 1);
        stream.flush();
        return out.toByteArray();
    }

    private static byte[] manifest(byte[] operation, MetaRoute route, byte[] body, Instant notBefore,
            Instant expires) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream stream = new DataOutputStream(out);
        stream.write("PANGROVA-META-NONROOT-BOOTSTRAP-MANIFEST-V1\0".getBytes(StandardCharsets.US_ASCII));
        stream.write(frame16(operation));
        stream.write(new byte[24]);
        stream.write(filled(32, (byte) 4));
        stream.writeLong(1);
        writeInstant(stream, notBefore);
        writeInstant(stream, expires);
        stream.write(frame32("descriptor".getBytes(StandardCharsets.US_ASCII)));
        stream.write(frame32(body));
        stream.flush();
        return out.toByteArray();
    }

    private static byte[] refresh(MetaRoute route, Instant notBefore, Instant expires) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream stream = new DataOutputStream(out);
        stream.write("PANGROVA-META-NONROOT-BOOTSTRAP-REFRESH-V1\0".getBytes(StandardCharsets.US_ASCII));
        stream.write(filled(32, (byte) 1));
        stream.writeLong(1);
        stream.writeLong(1);
        stream.writeLong(5);
        stream.write(filled(32, (byte) 2));
        writeRoute(stream, route);
        stream.write(new byte[24]);
        stream.write(filled(32, (byte) 3));
        writeInstant(stream, notBefore);
        writeInstant(stream, expires);
        stream.flush();
        return out.toByteArray();
    }

    private static void writeRoute(DataOutputStream stream, MetaRoute route) throws Exception {
        stream.write(frame16(route.clusterIncarnation()));
        stream.write(frame16(route.groupId()));
        stream.write(frame16(route.scopeId()));
        stream.writeLong(route.ownerEpoch());
        stream.writeLong(route.directoryRevision());
        stream.writeLong(route.authorityEpoch());
    }

    private static void writeInstant(DataOutputStream stream, Instant value) throws Exception {
        stream.writeLong(value.getEpochSecond());
        stream.writeInt(value.getNano());
    }

    private static AnchorInstant wireInstant(Instant value) {
        return MetaWireCodec.encodeInstant(value);
    }

    private static byte[] frame16(byte[] value) {
        if (value.length > 0xffff) throw new IllegalArgumentException("oversized frame");
        return concat(new byte[] {(byte) (value.length >>> 8), (byte) value.length}, value);
    }

    private static byte[] frame32(byte[] value) {
        return concat(new byte[] {(byte) (value.length >>> 24), (byte) (value.length >>> 16),
                (byte) (value.length >>> 8), (byte) value.length}, value);
    }

    private static byte[] concat(byte[]... parts) {
        int length = 0;
        for (byte[] part : parts) length += part.length;
        byte[] value = new byte[length];
        int offset = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, value, offset, part.length);
            offset += part.length;
        }
        return value;
    }

    private static byte[] filled(int length, byte value) {
        byte[] bytes = new byte[length];
        java.util.Arrays.fill(bytes, value);
        return bytes;
    }

    private static byte[] sha256(byte[] value) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(value);
    }

    private static RaftLogId log(long index) {
        return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(index).build();
    }
}
