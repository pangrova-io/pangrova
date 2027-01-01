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
import com.google.protobuf.CodedOutputStream;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.OriginalTaskRegistration;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.Partition;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.LanceClosedDataFile;
import org.pangrova.protocol.meta.v1.LanceBlobAcceptance;
import org.pangrova.protocol.meta.v1.ReadLanceBlobAcceptanceRequest;
import org.pangrova.protocol.meta.v1.ReadLanceBlobAcceptanceResponse;
import org.pangrova.protocol.meta.v1.LanceDeclarationObservation;
import org.pangrova.protocol.meta.v1.ReadLanceDeclarationRequest;
import org.pangrova.protocol.meta.v1.ReadLanceDeclarationResponse;
import org.pangrova.protocol.meta.v1.ManagedFormatOutcome;
import org.pangrova.protocol.meta.v1.OriginalTaskFrameReference;
import org.pangrova.protocol.meta.v1.OriginalTaskPartition;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.FinishOriginalSourceTaskRequest;
import org.pangrova.protocol.meta.v1.RegisterOriginalSourceTaskRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAcceptedOutcome;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceStageProgressOutcome;
import org.pangrova.protocol.meta.v1.SourceTaskProgressOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class SourcePublicationAuthorityClientTlsTest {
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    @TempDir Path temporary;

    @Test
    void onlyActualDirectEnteredCanBeClaimedAndResolutionNeverReenters() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var original = original(api, f.certificate, deadline);
            var workflow = workflow(deadline);
            var entered = assertInstanceOf(SourcePublicationAuthorityClient.Entered.class,
                    api.mutate(original, workflow));
            assertThrows(StatusRuntimeException.class, () -> entered.claim(original, workflow(deadline)));
            var foreign = original(api, f.certificate, deadline);
            assertThrows(StatusRuntimeException.class, () -> entered.claim(foreign, workflow));
            var receipt = entered.claim(original, workflow);
            assertThrows(StatusRuntimeException.class, () -> entered.claim(original, workflow));
            var replay = assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.mutate(original, workflow(deadline)));
            assertEquals(receipt, replay.receipt());
            var status = assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.resolve(original, deadline, workflow(deadline)));
            assertEquals(receipt, status.receipt());
            assertEquals(2, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void lostStageGrantOnlyResolvesTheFrozenOperation() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var original = original(api, f.certificate, deadline);
            f.service.mode = 2;
            var known = assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.mutateOrResolve(original, workflow(deadline)));
            assertEquals(f.service.lastMutation, f.service.status.getOriginal());
            assertEquals(f.service.lastMutation.getAbsoluteDeadline(), f.service.status.getStatusDeadline());
            assertEquals(original.operationId(), known.receipt().getOperationId());
            assertEquals(original.originalIntentSha256(), known.receipt().getIntentSha256());
            f.service.mode = 0;
            assertEquals(known, api.mutateOrResolve(original, workflow(deadline)));
            assertThrows(IllegalStateException.class, () -> api.mutate(original, workflow(deadline)));
            assertEquals(1, f.service.mutations.get());
            assertEquals(2, f.service.resolutions.get());
        }
    }

    @Test
    void onlyTheFirstDirectGrantPermitsIoAndRefusalsDoNotTriggerLookup() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var original = original(api, f.certificate, deadline);
            var workflow = workflow(deadline);
            var fresh = assertInstanceOf(SourcePublicationAuthorityClient.Entered.class,
                    api.mutateOrResolve(original, workflow));
            var receipt = fresh.claim(original, workflow);
            var replay = assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.mutateOrResolve(original, workflow));
            assertEquals(receipt, replay.receipt());
            assertThrows(StatusRuntimeException.class, () -> fresh.claim(original, workflow));
            f.service.refusal = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            var denied = assertInstanceOf(SourcePublicationAuthorityClient.Unavailable.class,
                    api.mutateOrResolve(original(api, f.certificate, deadline), workflow));
            assertEquals(f.service.refusal, denied.reason());
            assertEquals(2, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void wrongOrdinalAndLostReplyNeverGrantPhysicalIoOrRetry() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var original = original(api, f.certificate, deadline);
            f.service.mode = 1;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 3;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 4;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 2;
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            assertEquals(4, f.service.mutations.get());
            f.service.mode = 0;
            assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.resolve(original, deadline, workflow(deadline)));
            assertEquals(4, f.service.mutations.get());
        }
    }

    @Test
    void newlyEnteredRevisionMustBeStrictlyAfterRouteUnsigned() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var normal = f.client.sourcePublicationAuthority(route(6));
            var original = original(normal, f.certificate, deadline);
            f.service.mode = 8;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> normal.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            var high = f.client.sourcePublicationAuthority(route(Long.MIN_VALUE));
            var highOriginal = original(high, f.certificate, deadline);
            f.service.mode = 9;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> high.mutate(highOriginal, workflow(deadline)))
                            .getStatus().getCode());
            var lower = f.client.sourcePublicationAuthority(route(Long.MAX_VALUE));
            var lowerOriginal = original(lower, f.certificate, deadline);
            f.service.mode = 10;
            var live = workflow(deadline);
            var entered = assertInstanceOf(SourcePublicationAuthorityClient.Entered.class,
                    lower.mutate(lowerOriginal, live));
            assertEquals(Long.MIN_VALUE, entered.claim(lowerOriginal, live).getAppliedRevision());
            f.service.mode = 0;
            assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    lower.resolve(lowerOriginal, deadline, workflow(deadline)));
            assertEquals(3, f.service.mutations.get());
        }
    }

    private static MetaRoute route(long revision) {
        return new MetaRoute(ROUTE.clusterIncarnation(), ROUTE.groupId(), ROUTE.scopeId(), 1, revision, 1);
    }

    @Test
    void taskFrameStartRequiresExactTaskEntryAndAction() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var source = new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "raw", "events",
                    "table-id", "s3://bucket/dataset", "deployment", 1, 7, "aa".repeat(32));
            var coordinator = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query", "coord", "inc", 5,
                    Instant.ofEpochSecond(1), deadline.plusSeconds(10)), f.certificate, 6);
            var owner = new SourceTaskIntentCodec.Owner(source, coordinator, "writer", "14".repeat(32),
                    "15".repeat(32), 8, 9, "16".repeat(32));
            var role = new SourceTaskIntentCodec.Logical();
            var action = new SourceTaskIntentCodec.Start();
            var operation = ByteString.copyFromUtf8("task-frame-start");
            var original = api.originalTaskFrame(owner, role, f.certificate, action, operation, deadline);
            f.service.mode = 5;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 6;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 7;
            var workflow = workflow(deadline);
            var entered = assertInstanceOf(SourcePublicationAuthorityClient.Entered.class,
                    api.mutate(original, workflow));
            assertEquals(6, entered.claim(original, workflow).getTaskProgress().getAction());
            var encoded = SourceTaskIntentCodec.frame(owner, role, f.certificate, action, operation, deadline);
            assertEquals(encoded.intentSha256(), f.service.lastMutation.getIntentSha256());
            IntentEnvelopeAssertions.assertEnvelope(f.service.lastMutation.getTask(), 30,
                    encoded.canonicalOriginalBody(), encoded.intentSha256());
            assertThrows(StatusRuntimeException.class, () -> entered.claim(original, workflow));
            assertEquals(3, f.service.mutations.get());
        }
    }

    private static SourcePublicationAuthorityClient.OriginalCall original(SourcePublicationAuthorityClient api,
            String certificate, Instant deadline) {
        return api.originalStage(write(certificate, deadline, 8, 9), certificate,
                new SourcePublicationIntentCodec.Start(2), ByteString.copyFromUtf8("start"), deadline);
    }

    private static SourcePublicationIntentCodec.Write write(String certificate, Instant deadline,
            long baseHeadRevision, long baseVersion) {
        var source = new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "raw", "events",
                "table-id", "s3://bucket/dataset", "deployment", 1, 7, "aa".repeat(32));
        var owner = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query", "coord", "inc", 5,
                Instant.ofEpochSecond(1), deadline.plusSeconds(10)), certificate, 6);
        return new SourcePublicationIntentCodec.Write(source, owner, "writer", "05".repeat(32),
                "06".repeat(32), baseHeadRevision, baseVersion);
    }

    @Test
    void nativeAcceptanceMatchesOnlyTheNextPositiveVersionAndRevision() throws Exception {
        try (var f = new Fixture()) {
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var deadline = Instant.now().plusSeconds(30);
            var accept = new SourcePublicationIntentCodec.Acceptance("01".repeat(32), "02".repeat(32),
                    "03".repeat(32), "72".repeat(32));
            var outcome = SourceAcceptedOutcome.newBuilder()
                    .setNativeRootSha256(ByteString.copyFromUtf8("r".repeat(32)))
                    .setManifestSha256(ByteString.copyFromUtf8("m".repeat(32)));
            assertThrows(IllegalArgumentException.class, () -> write(f.certificate, deadline, 1, -1));
            assertThrows(IllegalArgumentException.class, () -> write(f.certificate, deadline, -1, 0));

            var first = api.originalAcceptance(write(f.certificate, deadline, 1, 0), accept,
                    "6d".repeat(32), ByteString.copyFromUtf8("first"), deadline);
            f.service.accepted = outcome.setVersion(1).setHeadRevision(2).build();
            var initial = assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.mutate(first, workflow(deadline)));
            assertEquals(f.service.accepted, initial.receipt().getAccepted());
            for (long invalid : new long[]{0, -1, Long.MIN_VALUE, 2}) {
                f.service.accepted = outcome.setVersion(invalid).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> api.resolve(first, deadline, workflow(deadline))).getStatus().getCode());
            }

            var last = api.originalAcceptance(write(f.certificate, deadline, Long.MAX_VALUE - 1,
                    Long.MAX_VALUE - 1), accept, "6d".repeat(32), ByteString.copyFromUtf8("last"), deadline);
            f.service.accepted = outcome.setVersion(Long.MAX_VALUE).setHeadRevision(Long.MAX_VALUE).build();
            assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.resolve(last, deadline, workflow(deadline)));
            var versionOverflow = api.originalAcceptance(write(f.certificate, deadline, 1, Long.MAX_VALUE),
                    accept, "6d".repeat(32), ByteString.copyFromUtf8("version-overflow"), deadline);
            f.service.accepted = outcome.setVersion(Long.MIN_VALUE).setHeadRevision(2).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> api.mutate(versionOverflow, workflow(deadline))).getStatus().getCode());
            var headOverflow = api.originalAcceptance(write(f.certificate, deadline, Long.MAX_VALUE, 0),
                    accept, "6d".repeat(32), ByteString.copyFromUtf8("head-overflow"), deadline);
            f.service.accepted = outcome.setVersion(1).setHeadRevision(Long.MIN_VALUE).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> api.resolve(headOverflow, deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(2, f.service.mutations.get());
        }
    }

    @Test
    void originalTaskRegistrationValidatesExactRequestFramesAndReceiptAndSurfacesUnavailable() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30).truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var registration = registration(deadline);
            var first = assertInstanceOf(SourcePublicationAuthorityClient.TaskRegistered.class,
                    api.registerOriginalTask(registration, workflow(deadline)));
            assertEquals(5, first.receipt().getTaskProgress().getAction());
            assertEquals(1, f.service.registrations.get());
            assertEquals(32, f.service.last.getTaskRequest().size());
            assertEquals(32, f.service.last.getAdmissionSeal().size());
            assertEquals(32, f.service.last.getOriginalWriteBinding().size());
            assertEquals(32, f.service.last.getAuthorizationReceiptSha256().size());
            assertEquals(1, f.service.last.getWriteBindingFrame().getProvider());
            assertEquals(2, f.service.last.getRequestFrame().getProvider());
            assertEquals(registration.writeBindingFrame().revision().objectKey(),
                    f.service.last.getWriteBindingFrame().getObjectKey());
            assertEquals(registration.requestFrame().revision().versionId(),
                    f.service.last.getRequestFrame().getVersionId());
            assertEquals(2, f.service.last.getPartitionsCount());
            assertEquals(0, f.service.last.getPartitions(0).getStage());
            assertEquals(0, f.service.last.getPartitions(0).getPartition());
            assertEquals(1, f.service.last.getPartitions(1).getStage());
            assertEquals(2, f.service.last.getPartitions(1).getPartition());
            assertEquals(deadline.truncatedTo(java.time.temporal.ChronoUnit.MILLIS).getEpochSecond(),
                    f.service.last.getAbsoluteDeadline().getEpochSecond());
            assertEquals(deadline.truncatedTo(java.time.temporal.ChronoUnit.MILLIS).getNano(),
                    f.service.last.getAbsoluteDeadline().getNano());

            f.service.mode = 1;
            assertInstanceOf(SourcePublicationAuthorityClient.Unavailable.class,
                    api.registerOriginalTask(registration, workflow(deadline)));
            f.service.mode = 2;
            var unavailable = assertInstanceOf(SourcePublicationAuthorityClient.Unavailable.class,
                    api.registerOriginalTask(registration, workflow(deadline)));
            assertEquals(org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.NO_QUORUM,
                    unavailable.reason());
            f.service.mode = 3;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class,
                            () -> api.registerOriginalTask(registration, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 4;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class,
                            () -> api.registerOriginalTask(registration, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 5;
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class,
                            () -> api.registerOriginalTask(registration, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 0;
            var replayed = assertInstanceOf(SourcePublicationAuthorityClient.TaskRegistered.class,
                    api.registerOriginalTask(registration, workflow(deadline)));
            assertEquals(first.receipt(), replayed.receipt());
            assertEquals(7, f.service.registrations.get());
        }
    }

    @Test
    void originalTaskLossOnlyReadsTheBoundOperationIncludingRepeatedWorkerNotifications() throws Exception {
        try (var f = new Fixture()) {
            var deadline = Instant.now().plusSeconds(30).truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var input = registration(deadline);
            f.service.mode = 6;
            var registered = assertInstanceOf(SourcePublicationAuthorityClient.TaskRegistered.class,
                    api.registerOriginalTask(input, workflow(deadline)));
            assertEquals(5, registered.receipt().getTaskProgress().getAction());
            assertEquals(1, f.service.registrations.get());
            assertEquals(1, f.service.resolutions.get());

            var call = api.originalTerminal(input.executionId(), input.taskId(), 7, input.taskRequest(),
                    new byte[]{1}, input.taskRequest(), input.requestFrame(), deadline);
            f.service.mode = 5;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> call.confirm(workflow(deadline))).getStatus().getCode());
            f.service.mode = 7;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> call.confirm(workflow(deadline))).getStatus().getCode());
            f.service.mode = 6;
            var receipt = assertInstanceOf(SourcePublicationAuthorityClient.TaskRegistered.class,
                    call.confirm(workflow(deadline))).receipt();
            assertEquals(9, receipt.getTaskProgress().getAction());
            assertEquals(1, f.service.finishes.get());
            assertEquals(4, f.service.resolutions.get());
            f.service.mode = 8;
            var recovered = assertInstanceOf(SourcePublicationAuthorityClient.TaskRegistered.class,
                    api.registerOriginalTask(input, workflow(deadline)));
            assertEquals(registered.receipt(), recovered.receipt());
            assertEquals(2, f.service.registrations.get());
            assertEquals(5, f.service.resolutions.get());
        }
    }

    @Test
    void registrationSelectorsRequireAtMost128Utf8BytesEachBeforeDispatch() throws Exception {
        String exact = Character.toString(0x1f680).repeat(32);
        try (var f = new Fixture()) {
            var deadline = Instant.now().plusSeconds(30).truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
            var source = registration(deadline);
            var input = new OriginalTaskRegistration(exact, exact, exact, source.taskRequest(),
                    source.admissionSeal(), source.originalWriteBinding(), source.authorizationReceiptSha256(),
                    source.writeBindingFrame(), source.requestFrame(), source.partitions(), deadline);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            assertInstanceOf(SourcePublicationAuthorityClient.TaskRegistered.class,
                    api.registerOriginalTask(input, workflow(deadline)));
            var expected = ByteString.copyFromUtf8(exact);
            assertEquals(128, expected.size());
            assertEquals(expected, f.service.last.getExecutionIdBytes());
            assertEquals(expected, f.service.last.getTaskIdBytes());
            assertEquals(expected, f.service.last.getWorkerIdBytes());
            for (String invalid : List.of(exact + "x", "a".repeat(129), "x\0", "x\ud800", "\udc00x")) {
                assertThrows(IllegalArgumentException.class, () -> OriginalTaskRegistration.requireInputs(
                        invalid, "task", "worker", source.taskRequest(), source.admissionSeal(),
                        source.originalWriteBinding(), source.partitions(), deadline));
                assertThrows(IllegalArgumentException.class, () -> OriginalTaskRegistration.requireInputs(
                        "execution", invalid, "worker", source.taskRequest(), source.admissionSeal(),
                        source.originalWriteBinding(), source.partitions(), deadline));
                assertThrows(IllegalArgumentException.class, () -> OriginalTaskRegistration.requireInputs(
                        "execution", "task", invalid, source.taskRequest(), source.admissionSeal(),
                        source.originalWriteBinding(), source.partitions(), deadline));
            }
            assertThrows(IllegalArgumentException.class, () -> OriginalTaskRegistration.requireInputs(
                    AnchorIdentity.ROOT_RECOVERY_EXECUTION, "task", "worker", source.taskRequest(),
                    source.admissionSeal(), source.originalWriteBinding(), source.partitions(), deadline));
            assertEquals(1, f.service.registrations.get());
        }
    }

    @Test
    void registrationBindsBothFramesAndRejectsInexactDeadlinesAndExcessiveBytes() {
        var deadline = Instant.ofEpochSecond(200);
        var input = registration(deadline);
        byte[] task = input.taskRequest();
        byte[] write = input.originalWriteBinding();
        task[0] ^= 1;
        write[0] ^= 1;
        assertThrows(IllegalArgumentException.class, () -> new OriginalTaskRegistration(
                input.executionId(), input.taskId(), input.workerId(), task, input.admissionSeal(),
                input.originalWriteBinding(), input.authorizationReceiptSha256(), input.writeBindingFrame(),
                input.requestFrame(), input.partitions(), deadline));
        assertThrows(IllegalArgumentException.class, () -> new OriginalTaskRegistration(
                input.executionId(), input.taskId(), input.workerId(), input.taskRequest(), input.admissionSeal(),
                write, input.authorizationReceiptSha256(), input.writeBindingFrame(), input.requestFrame(),
                input.partitions(), deadline));
        var revision = input.requestFrame().revision();
        var larger = new TransferObject(new ExactObjectRevision(revision.provider(), revision.scopeSha256(),
                revision.objectKey(), revision.versionId(), revision.sizeBytes() + 1),
                input.requestFrame().contentSha256());
        assertThrows(IllegalArgumentException.class, () -> new OriginalTaskRegistration(
                input.executionId(), input.taskId(), input.workerId(), input.taskRequest(), input.admissionSeal(),
                input.originalWriteBinding(), input.authorizationReceiptSha256(), input.writeBindingFrame(),
                larger, input.partitions(), deadline));
        OriginalTaskRegistration.requireInputs(
                "e", "t", "w", task, new byte[65536], write, input.partitions(), deadline);
        assertThrows(IllegalArgumentException.class, () -> OriginalTaskRegistration.requireInputs(
                "e", "t", "w", task, new byte[65537], write, input.partitions(), deadline));
        assertThrows(IllegalArgumentException.class, () -> OriginalTaskRegistration.requireInputs(
                "e", "t", "w", task, input.admissionSeal(), write, input.partitions(), deadline.plusNanos(1)));
        assertThrows(IllegalArgumentException.class, () -> OriginalTaskRegistration.requireInputs(
                "e", "t", "w", task, input.admissionSeal(), write, input.partitions(),
                Instant.ofEpochMilli(Long.MAX_VALUE).plusMillis(1)));
        byte[] half = new byte[4 * 1024 * 1024];
        assertThrows(IllegalArgumentException.class, () -> OriginalTaskRegistration.requireInputs(
                "e", "t", "w", half, input.admissionSeal(), half, input.partitions(), deadline));
    }

    @Test
    void registrationRetainsExactly256PartitionsAndRejectsAnEmptyOrLargerRoster() {
        var deadline = Instant.ofEpochSecond(200);
        var digest = registration(deadline).authorizationReceiptSha256();
        var roster = new java.util.ArrayList<Partition>();
        assertThrows(IllegalArgumentException.class, () -> registration(deadline, digest, roster));
        for (int i = 0; i < 256; i++) roster.add(new Partition(0, i));
        var accepted = registration(deadline, digest, roster);
        roster.add(new Partition(0, 256));
        assertEquals(256, accepted.partitions().size());
        assertEquals(new Partition(0, 255), accepted.partitions().get(255));
        assertThrows(IllegalArgumentException.class, () -> registration(deadline, digest, roster));
    }

    @Test
    void registrationRejectsZeroOrMalformedDigestsAndNoncanonicalPartitions() {
        var first = new Partition(0, 0);
        var second = new Partition(0, Integer.MAX_VALUE);
        var deadline = Instant.ofEpochSecond(200);
        for (int length : new int[]{31, 32, 33}) {
            byte[] invalid = new byte[length];
            if (length != 32) invalid[0] = 1;
            assertThrows(IllegalArgumentException.class, () -> registration(deadline, invalid, List.of(first)));
        }
        assertThrows(IllegalArgumentException.class, () -> new Partition(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> new Partition(0, -1));
        byte[] digest = new byte[32];
        digest[31] = 1;
        assertThrows(IllegalArgumentException.class, () -> registration(deadline, digest, List.of(first, first)));
        assertThrows(IllegalArgumentException.class, () -> registration(deadline, digest, List.of(second, first)));
        var registration = registration(deadline, digest, List.of(first, second));
        digest[31] = 0;
        registration.authorizationReceiptSha256()[31] = 0;
        assertEquals(1, registration.authorizationReceiptSha256()[31]);
        assertEquals(List.of(first, second), registration.partitions());
    }

    private static SourcePublicationAuthorityClient.OriginalTaskRegistration registration(Instant deadline) {
        return registration(deadline, java.util.HexFormat.of().parseHex("07".repeat(32)),
                List.of(new Partition(0, 0),
                        new Partition(1, 2)));
    }

    private static SourcePublicationAuthorityClient.OriginalTaskRegistration registration(
            Instant deadline, byte[] digest, List<Partition> partitions) {
        byte[] task = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
                17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32};
        byte[] write = new byte[32];
        String writeHash = Sha256Digests.sha256Hex(write);
        String taskHash = Sha256Digests.sha256Hex(task);
        var writeRef = new TransferObject(new ExactObjectRevision(StorageType.S3, "11".repeat(32),
                "private/source-frames/" + "22".repeat(32) + "/1/logical/" + writeHash + ".pb",
                "write-version", write.length), writeHash);
        var requestRef = new TransferObject(new ExactObjectRevision(StorageType.OSS, "44".repeat(32),
                "private/source-frames/" + "22".repeat(32) + "/2/" + "55".repeat(32) + "/" + taskHash + ".pb",
                "request-version", task.length), taskHash);
        return new OriginalTaskRegistration("execution", "task-1", "worker-a",
                task, new byte[32], write, digest, writeRef, requestRef, partitions,
                deadline.truncatedTo(java.time.temporal.ChronoUnit.MILLIS));
    }

    @Test
    void nativeKnownReceiptAndResolutionNeverGrantPhysicalIoOrAcceptWrongAction() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var identity = new ManagedFormatIntentCodec.Identity("tenant", "native", "db", "t", "inc", 1,
                    UUID.fromString("04040404-0404-0404-0404-040404040404"), "s3://bucket/db/t", "07".repeat(32),
                    ByteString.copyFromUtf8("original-sdk"));
            var policy = new ObjectRef(new ExactObjectRevision(StorageType.S3, "5a".repeat(32),
                    "private/native-proof/native-policy/" + "5b".repeat(32) + ".bin", "original-version", 100),
                    "5d".repeat(32));
            var namespace = new ManagedFormatIntentCodec.Namespace("s3://control/private/native-proof",
                    "5a".repeat(32), "5c".repeat(32), "5b".repeat(32), policy);
            assertThrows(IllegalArgumentException.class, () -> new ManagedFormatIntentCodec.Namespace(
                    namespace.rootUri(), "5a".repeat(31) + "5f", namespace.exclusiveNamespaceSha256(),
                    namespace.signedPolicySha256(), policy));
            var owner = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query", "coordinator", "process", 1,
                    Instant.ofEpochSecond(1), deadline.plusSeconds(10)), f.certificate, 1);
            var write = new ManagedFormatIntentCodec.Write(ManagedFormatIntentCodec.Format.PAIMON, identity, namespace,
                    owner, "writer", "08".repeat(32), "09".repeat(32), "0a".repeat(32), "0b".repeat(32),
                    "0c".repeat(32), "0d".repeat(32), "0e".repeat(32), "0f".repeat(32), 1);
            var effect = new ManagedFormatIntentCodec.SlotEffect(new ManagedFormatIntentCodec.WriteCheckpoint(
                    UUID.fromString("50414e47-534c-8000-8000-000000000001")), "29".repeat(32), "2a".repeat(32),
                    new ManagedFormatIntentCodec.ProviderAdmit(RaftLogId.newBuilder().setTerm(1).setNodeId(1)
                            .setIndex(6).build(), new ManagedFormatIntentCodec.Actor(f.certificate, "1f".repeat(32), 1),
                            "2b".repeat(32)));
            var original = api.originalManagedFormat(write, effect, ByteString.copyFromUtf8("native-action6"), deadline);
            f.service.mode = 11;
            var receipt = assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.mutate(original, workflow(deadline))).receipt();
            assertEquals(receipt, assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.resolve(original, deadline, workflow(deadline))).receipt());
            for (int mode = 12; mode <= 15; mode++) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS,
                        assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                                .getStatus().getCode());
            }
            assertEquals(5, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void acceptedBlobBindsTheOriginalExecutionAndRetainsFieldZeroAcrossExactLookup() throws Exception {
        try (var f = new Fixture()) {
            var api = f.client.sourcePublicationAuthority(ROUTE).lanceDeclarations();
            var actor = new SourceCoordinatorActor(java.util.HexFormat.of().parseHex(f.certificate), 1, "c", "i");
            var name = new LanceDeclarationClient.Name("tenant", "user", 1, "lake", "generation", 1, "db", "t");
            var deadline = Instant.now().plusSeconds(30);
            var receipt = api.acceptedBlob(actor, name, 2, java.util.Optional.of("query"), java.util.Optional.empty(),
                    deadline, workflow(deadline));
            assertEquals(0, receipt.fieldId());
            assertEquals(2, receipt.rows());
            assertEquals("original-v2", receipt.manifest().revision().versionId());
            assertEquals(321, receipt.manifest().revision().sizeBytes());
            assertEquals(receipt.manifestSha256(), receipt.manifest().sha256());
            assertEquals(receipt, api.acceptedBlob(actor, name, 2, java.util.Optional.empty(),
                    java.util.Optional.of(receipt.commitFingerprint()), deadline, workflow(deadline)));
            for (int mode = 1; mode <= 8; mode++) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                        api.acceptedBlob(actor, name, 2, java.util.Optional.of("query"), java.util.Optional.empty(),
                                deadline, workflow(deadline))).getStatus().getCode());
            }
        }
    }

    @Test
    void originalOssBtreeRequiresFreshEntryAndResolvesOnlyTheExactReceipt() throws Exception {
        try (var f = new Fixture()) {
            var api = f.client.sourcePublicationAuthority(ROUTE).lanceDeclarations();
            var until = Instant.ofEpochMilli(System.currentTimeMillis() + 30_000);
            var deadline = workflow(until);
            var source = new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "sales", "files",
                    "files", "oss://bucket/files.lance", "ci", 1, 2, "03".repeat(32));
            var name = new LanceDeclarationClient.Name("tenant", "actor", 9, "lake", "ci", 2, "sales", "files");
            var anchor = new ExecutionAnchor("query", "coord", "process", 5, Instant.ofEpochSecond(1), until);
            var original = new LanceOfficialBtreeSource(new SourceCatalogIntentCodec.DdlOwner(anchor, f.certificate, 1),
                    "02".repeat(32), name, source, "by_id", 1, "04".repeat(32));
            var signer = ByteString.copyFromUtf8("a".repeat(32));
            var signature = ByteString.copyFromUtf8("s".repeat(64));
            var producer = new LanceOfficialBtreeClaim.Named("builder", signer, ByteString.copyFromUtf8("b"), signature);
            var observer = new LanceOfficialBtreeClaim.Named("observer", signer, ByteString.copyFromUtf8("o"), signature);
            var qualified = new LanceOfficialBtreeClaim.Receipt(
                    new LanceOfficialBtreeClaim.Request(original, producer, observer), 5, signer);
            var scan = org.pangrova.protocol.v2.DatasetScanPartitionsRequest.newBuilder()
                    .setOriginalOssSelectedOwner(org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner
                            .newBuilder().setWorkerId("observer")).setIncludeOriginalFields(true)
                    .setDeadlineEpochMs(until.toEpochMilli()).build();
            var wrong = scan.toBuilder().setOriginalOssSelectedOwner(scan.getOriginalOssSelectedOwner().toBuilder()
                    .setWorkerId("builder")).build();
            assertThrows(SecurityException.class, () -> api.issueOriginalOssBtreeSchema(qualified, wrong, until, deadline));
            assertEquals(0, f.service.mutations.get());
            var issued = api.issueOriginalOssBtreeSchema(qualified, scan, until, deadline);
            issued.requireOriginal(deadline);
            assertEquals(1, f.service.mutations.get());
            f.service.mode = 1;
            assertThrows(SecurityException.class, () -> issued.requireOriginal(deadline));
            assertEquals(1, f.service.mutations.get());
            f.service.mode = 0;
            assertThrows(IllegalStateException.class, () -> api.issueOriginalOssBtreeSchema(qualified, scan, until, deadline));
            f.service.mode = 2;
            assertThrows(IllegalStateException.class, () -> api.issueOriginalOssBtreeSchema(qualified, scan, until, deadline));
            assertEquals(3, f.service.mutations.get());
            assertEquals(3, f.service.resolutions.get());
        }
    }

    @Test
    void originalLanceCreateRecoversOnlyItsOwnReceiptAndRequiresExactReadSelection() throws Exception {
        try (var f = new Fixture()) {
            var api = f.client.sourcePublicationAuthority(ROUTE).lanceDeclarations();
            var acceptance = "02".repeat(32);
            var id = LanceDeclarationClient.physicalId("query", acceptance);
            assertEquals("5b0d0ca0-ad30-8ea4-95e9-faf24d1b0741", id);
            var deadline = Instant.now().plusSeconds(30);
            var anchor = new ExecutionAnchor("query", "c", "i", 1, Instant.ofEpochSecond(1), deadline.plusSeconds(5));
            var source = new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "sales", "files",
                    id, "s3://bucket/" + id + ".lance", "ci", 1, 2, "03".repeat(32));
            var schema = ByteString.copyFrom(java.util.HexFormat.of().parseHex("04".repeat(32)));
            var document = ByteString.copyFromUtf8("original");
            var proof = new LanceDeclarationClient.Intent(new SourceCatalogIntentCodec.DdlOwner(anchor,
                    "01".repeat(32), 1), acceptance, "actor", 9, 5, source, schema, document);
            assertEquals("d5263184d3a3462422ceb212e97d0439f6e85e15feab4aab561d441c5e2d1b92", proof.statementSha256());
            var intent = new LanceDeclarationClient.Intent(new SourceCatalogIntentCodec.DdlOwner(anchor,
                    f.certificate, 1), acceptance, "actor", 9, 5, source, schema, document);
            f.service.mode = 2;
            assertEquals(7, api.create(intent, deadline, workflow(deadline)));
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            var actor = new SourceCoordinatorActor(java.util.HexFormat.of().parseHex(f.certificate), 1, "c", "i");
            var target = new StageImportAuthorityClient.Destination("tenant", "actor", 9, "lake", "ci", 2,
                    "sales", "files", UUID.randomUUID(), id, source.datasetUri());
            f.service.mode = 0;
            var observed = api.read(actor, target, deadline, workflow(deadline));
            assertEquals(document, observed.document());
            assertEquals("version1", observed.parent().orElseThrow().manifest().revision().versionId());
            assertEquals("68".repeat(32), observed.payloadSha256());
            for (int i = 1; i <= 5; i++) {
                f.service.mode = i;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                        api.read(actor, target, deadline, workflow(deadline))).getStatus().getCode());
            }
        }
    }

    @Test
    void ordinaryFilesRequireTheOriginalWorkerAndOnlyDirectEntryGrantsPut() throws Exception {
        try (var f = new Fixture()) {
            var api = f.client.sourcePublicationAuthority(ROUTE).ordinarySlots();
            var actor = new SourceCoordinatorActor(java.util.HexFormat.of().parseHex(f.certificate), 1, "c", "i");
            var deadline = Instant.now().plusSeconds(30);
            var output = new org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Output(
                    org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole.DATA, 64, "06".repeat(32));
            var target = new ExactObjectRevision.Target(StorageType.S3, "03".repeat(32), "t/data/a.lance", 64);
            var slot = LanceOrdinarySlotClient.slot("01".repeat(32), "task", "domain", "worker", output, target);
            var call = new LanceOrdinarySlotClient.Call(actor, "task", "domain", "worker", slot,
                    deadline, workflow(deadline));
            assertThrows(StatusRuntimeException.class, () -> new LanceOrdinarySlotClient.Call(actor,
                    "task", "domain", "other", slot, deadline, workflow(deadline)));
            assertThrows(StatusRuntimeException.class, () -> new LanceOrdinarySlotClient.Call(actor,
                    "another", "domain", "worker", slot, deadline, workflow(deadline)));
            api.start(call);
            assertThrows(IllegalStateException.class, () -> api.start(call));
            f.service.mode = 2;
            var lost = assertThrows(IllegalStateException.class, () -> api.start(call));
            assertEquals("Original source entry was committed without delivery of its permit", lost.getMessage());
            assertEquals(3, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            api.acknowledge(call, target.acknowledged("original"));
            assertEquals(4, f.service.mutations.get());
            assertEquals(2, f.service.resolutions.get());
            var other = new ExactObjectRevision.Target(StorageType.S3, "03".repeat(32), "t/data/b.lance", 64);
            assertThrows(StatusRuntimeException.class, () -> api.acknowledge(call, other.acknowledged("original")));
            assertEquals(4, f.service.mutations.get());
        }
    }

    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
    }

    private static final class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        final AtomicInteger mutations = new AtomicInteger();
        final AtomicInteger resolutions = new AtomicInteger();
        final AtomicInteger registrations = new AtomicInteger();
        final AtomicInteger finishes = new AtomicInteger();
        volatile FinishOriginalSourceTaskRequest terminal;
        volatile RegisterOriginalSourceTaskRequest last;
        volatile SourceAuthorityMutationRequest lastMutation;
        volatile SourceAcceptedOutcome accepted;
        volatile int mode;
        volatile ResolveSourceAuthorityRequest status;
        volatile SourceAuthorityUnavailable.Reason refusal;

        @Override
        public void registerOriginalSourceTask(RegisterOriginalSourceTaskRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            registrations.incrementAndGet();
            last = request;
            if (mode == 8) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.newBuilder()
                                .setReason(org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason
                                        .UNAVAILABLE)).build());
                out.onCompleted();
                return;
            }
            if (mode == 5 || mode == 6) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            if (mode == 1) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.newBuilder()
                                .setReason(org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason
                                        .PERMISSION_DENIED)).build());
                out.onCompleted();
                return;
            }
            if (mode == 2) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.newBuilder()
                                .setReason(org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason
                                        .NO_QUORUM)).build());
                out.onCompleted();
                return;
            }
            var operation = registrationOperationId(request);
            var receipt = SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(mode == 3 ? ByteString.copyFrom(new byte[32]) : operation)
                    .setIntentSha256(ByteString.copyFromUtf8("i".repeat(32)))
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(7)
                    .setTaskProgress(SourceTaskProgressOutcome.newBuilder()
                            .setAction(mode == 4 ? 4 : 5)
                            .setStateSha256(ByteString.copyFromUtf8("a".repeat(32)))).build();
            out.onNext(SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build());
            out.onCompleted();
        }

        @Override
        public void finishOriginalSourceTask(FinishOriginalSourceTaskRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            terminal = request;
            finishes.incrementAndGet();
            out.onError(Status.DEADLINE_EXCEEDED.asRuntimeException());
        }

        private static ByteString registrationOperationId(RegisterOriginalSourceTaskRequest request) {
            return taskOperationId(request, "SELECTION");
        }

        private static ByteString taskOperationId(com.google.protobuf.MessageLite request, String operation) {
            var digest = Sha256Digests.sha256();
            digest.update(("PANGROVA-META-ORIGINAL-SOURCE-TASK-" + operation + "-OP-V17\0")
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            try (var sink = new java.security.DigestOutputStream(
                    java.io.OutputStream.nullOutputStream(), digest)) {
                var coded = CodedOutputStream.newInstance(sink);
                coded.useDeterministicSerialization();
                request.writeTo(coded);
                coded.flush();
            } catch (java.io.IOException failure) {
                throw new AssertionError(failure);
            }
            return ByteString.copyFrom(digest.digest());
        }

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            lastMutation = request;
            int count = mutations.incrementAndGet();
            if (refusal != null) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder().setReason(refusal)).build());
                out.onCompleted();
                return;
            }
            if (mode == 2) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            var response = SourceAuthorityMutationResponse.newBuilder();
            var receipt = receipt(request, mode == 1 ? 3 : 2, mode == 3 ? 1 : 2);
            if (mode == 4) {
                receipt = receipt.toBuilder().setAppliedRevision(request.getRoute().getDirectoryRevision()).build();
            }
            if (request.hasLanceOfficialBtree()) {
                var exact = receipt.toBuilder().setLanceOfficialBtreeSha256(ByteString.copyFromUtf8("r".repeat(32)));
                if (count == 1) {
                    response.setEntered(SourceAuthorityEntered.newBuilder()
                            .setKind(SourceAuthorityEntered.Kind.NATIVE_PROVIDER).setReceipt(exact));
                } else {
                    response.setReceipt(exact);
                }
            } else if (request.hasLanceOrdinarySlot()) {
                var exact = receipt.toBuilder().setLanceOrdinarySlotSha256(request.getOperationId());
                if (count == 1) {
                    response.setEntered(SourceAuthorityEntered.newBuilder()
                            .setKind(SourceAuthorityEntered.Kind.LANCE_ORDINARY_SLOT).setReceipt(exact));
                } else {
                    response.setReceipt(exact);
                }
            } else if (request.hasAccept()) {
                response.setReceipt(receipt.toBuilder().setAccepted(accepted));
            } else if (mode >= 11 && mode <= 15) {
                receipt = nativeReceipt(request, mode);
                if (mode == 12) response.setEntered(SourceAuthorityEntered.newBuilder()
                        .setKind(SourceAuthorityEntered.Kind.NATIVE_PROVIDER).setReceipt(receipt));
                else response.setReceipt(receipt);
            } else if (mode == 8 || mode == 9 || mode == 10) {
                long revision = switch (mode) {
                    case 8 -> request.getRoute().getDirectoryRevision() - 1;
                    case 9 -> Long.MAX_VALUE;
                    default -> Long.MIN_VALUE;
                };
                receipt = receipt.toBuilder().setAppliedRevision(revision).build();
                response.setEntered(SourceAuthorityEntered.newBuilder().setKind(SourceAuthorityEntered.Kind.STAGE)
                        .setReceipt(receipt));
            } else if (mode >= 5) {
                receipt = receipt.toBuilder().setTaskProgress(SourceTaskProgressOutcome.newBuilder()
                        .setAction(mode == 6 ? 7 : 6).setStateSha256(ByteString.copyFromUtf8("a".repeat(32))))
                        .build();
                response.setEntered(SourceAuthorityEntered.newBuilder().setKind(mode == 5
                        ? SourceAuthorityEntered.Kind.TASK : SourceAuthorityEntered.Kind.STAGE).setReceipt(receipt));
            } else if (count == 1 || mode == 1 || mode == 3 || mode == 4) {
                response.setEntered(SourceAuthorityEntered.newBuilder().setKind(SourceAuthorityEntered.Kind.STAGE)
                        .setReceipt(receipt));
            } else {
                response.setReceipt(receipt);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void readLanceBlobAcceptance(ReadLanceBlobAcceptanceRequest request,
                StreamObserver<ReadLanceBlobAcceptanceResponse> out) {
            var now = Instant.now();
            var row = LanceBlobAcceptance.newBuilder().setOriginal(request)
                    .setFingerprint(ByteString.copyFromUtf8("f".repeat(32))).setExecutionId("query")
                    .setDatasetUri("s3://warehouse/data/table.lance").setRows(2).setBlobFieldId(0)
                    .setManifestSha256(ByteString.copyFromUtf8("m".repeat(32)))
                    .setStorageScopeSha256(ByteString.copyFromUtf8("s".repeat(32)))
                    .setObservedAt(MetaWireCodec.encodeInstant(now))
                    .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(4)))
                    .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(7));
            row.getManifestBuilder().setObjectKey("data/table.lance/_pangrova/prepared/" + "66".repeat(32) + ".manifest")
                    .setVersionId("original-v2").setSizeBytes(321).setSha256(row.getManifestSha256());
            if (mode == 5) row.clearManifest();
            if (mode == 6) row.getManifestBuilder().setSha256(ByteString.copyFromUtf8("x".repeat(32)));
            if (mode == 7) row.getManifestBuilder().setObjectKey("foreign/table/v2");
            if (mode == 8) row.getManifestBuilder().setVersionId("null");
            if (mode == 1) row.clearBlobFieldId();
            if (mode == 2) row.setExecutionId("other");
            if (mode == 3) row.getOriginalBuilder().setVersion(3);
            if (mode == 4) row.clearManifestSha256();
            out.onNext(ReadLanceBlobAcceptanceResponse.newBuilder().setObservation(row).build());
            out.onCompleted();
        }

        @Override
        public void readLanceDeclaration(ReadLanceDeclarationRequest request,
                StreamObserver<ReadLanceDeclarationResponse> out) {
            var selected = request.toBuilder();
            if (mode == 1) selected.setAuthorizationRevision(request.getAuthorizationRevision() + 1);
            if (mode == 2) selected.setPhysicalId("recreated");
            var bytes = ByteString.copyFromUtf8("original");
            var now = Instant.now();
            var row = LanceDeclarationObservation.newBuilder().setSelection(selected)
                    .setPhysicalId(request.getPhysicalId()).setTableUuid(request.getTableUuid())
                    .setDatasetUri(request.getDatasetUri())
                    .setExactStorageScopeSha256(ByteString.copyFromUtf8("s".repeat(32)))
                    .setObservedAt(MetaWireCodec.encodeInstant(now))
                    .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(4)))
                    .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(7))
                    .setGeneration(1).setHeadRevision(2).setVersion(1).setRowCount(9)
                    .setHeadPayloadSha256(ByteString.copyFromUtf8("h".repeat(32)))
                    .setCommitFingerprint(ByteString.copyFromUtf8("f".repeat(32)))
                    .setManifest(LanceClosedDataFile.newBuilder().setVersionId("version1").setSizeBytes(128)
                            .setObjectKey(request.getPhysicalId() + ".lance/_pangrova/prepared/"
                                    + (mode == 5 ? "ff" : "66").repeat(32) + ".manifest")
                            .setSha256(ByteString.copyFromUtf8("d".repeat(32))))
                    .setDeclaration(mode == 3 ? ByteString.copyFromUtf8("changed") : bytes)
                    .setDeclarationSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(bytes.toByteArray())))
                    .setSchemaSha256(ByteString.copyFromUtf8("a".repeat(32)));
            if (mode == 4) row.clearManifest();
            out.onNext(ReadLanceDeclarationResponse.newBuilder().setObservation(row).build());
            out.onCompleted();
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            status = request;
            resolutions.incrementAndGet();
            if (request.hasRegistration() || request.hasFinish()) {
                boolean registration = request.hasRegistration();
                if (mode == 5 || request.hasOriginal() || registration == request.hasFinish()
                        || !(registration ? request.getRegistration().equals(last) : request.getFinish().equals(terminal))) {
                    out.onError(Status.UNAVAILABLE.asRuntimeException());
                    return;
                }
                var operation = registration ? registrationOperationId(last) : taskOperationId(terminal, "FINISH");
                var receipt = SourceAuthorityMutationReceipt.newBuilder()
                        .setOperationId(mode == 7 ? registrationOperationId(last) : operation)
                        .setIntentSha256(ByteString.copyFromUtf8("i".repeat(32)))
                        .setOriginalDeadline(registration ? last.getAbsoluteDeadline() : terminal.getAbsoluteDeadline())
                        .setAppliedRevision(7)
                        .setTaskProgress(SourceTaskProgressOutcome.newBuilder().setAction(registration ? 5 : 9)
                                .setStateSha256(ByteString.copyFromUtf8("a".repeat(32))));
                out.onNext(ResolveSourceAuthorityResponse.newBuilder().setReceipt(receipt).build());
                out.onCompleted();
                return;
            }
            var exact = request.getOriginal().hasManagedFormat() ? nativeReceipt(request.getOriginal(), 11)
                    : receipt(request.getOriginal(), 2, 2);
            if (request.getOriginal().hasLanceOfficialBtree()) {
                var digest = ByteString.copyFromUtf8((mode == 1 ? "x" : "r").repeat(32));
                exact = exact.toBuilder().setLanceOfficialBtreeSha256(digest).build();
            }
            if (request.getOriginal().hasLanceDeclaration()) {
                exact = exact.toBuilder().setLanceDeclarationSha256(request.getOriginal().getOperationId()).build();
            }
            if (request.getOriginal().hasLanceOrdinarySlot()) {
                exact = exact.toBuilder().setLanceOrdinarySlotSha256(request.getOriginal().getOperationId()).build();
            }
            if (request.getOriginal().hasAccept()) exact = exact.toBuilder().setAccepted(accepted).build();
            out.onNext(ResolveSourceAuthorityResponse.newBuilder().setReceipt(exact).build());
            out.onCompleted();
        }

        private static SourceAuthorityMutationReceipt nativeReceipt(SourceAuthorityMutationRequest original, int mode) {
            var value = ManagedFormatOutcome.newBuilder().setFormat(mode == 15 ? ManagedFormatOutcome.Format.ICEBERG
                    : ManagedFormatOutcome.Format.PAIMON).setAction(mode == 13 ? 7 : 6)
                    .setJournalSha256(ByteString.copyFromUtf8("j".repeat(32)))
                    .setHeadSha256(ByteString.copyFromUtf8("h".repeat(32)));
            if (mode != 14) value.setEffectStateSha256(ByteString.copyFromUtf8("e".repeat(32)));
            return receipt(original, 2, 2).toBuilder().setManagedFormat(value).build();
        }

        private static SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest original, int ordinal,
                int phase) {
            return SourceAuthorityMutationReceipt.newBuilder().setOperationId(original.getOperationId())
                    .setIntentSha256(original.getIntentSha256()).setOriginalDeadline(original.getAbsoluteDeadline())
                    .setAppliedRevision(7).setStageProgress(SourceStageProgressOutcome.newBuilder().setAction(3)
                            .setPhase(phase).setOrdinal(ordinal).setStateSha256(ByteString.copyFromUtf8("a".repeat(32))))
                    .build();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final String certificate;
        final FixtureService service = new FixtureService();

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            certificate = fingerprint(clientIdentity.certificateChain());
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

        @Override
        public void close() throws Exception {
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
