package org.pangrova.server.worker.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteRequest;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationRequest;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationResponse;
import org.pangrova.protocol.meta.v1.ResolvedScopeRoute;
import org.pangrova.protocol.meta.v1.RootDirectoryReadServiceGrpc;
import org.pangrova.protocol.meta.v1.WorkerMutationReceipt;
import org.pangrova.protocol.meta.v1.WorkerMutationRejected;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationResponse;
import org.pangrova.protocol.meta.v1.WorkerRegistryServiceGrpc;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Keeps the actual host connection and process ledger until the original registration is resolved. */
final class WorkerMetaMembershipTlsTest {
    @Test
    @Timeout(60)
    void unresolvedRegistrationRetainsOneOwnerAndOneAuthenticatedConnection(@TempDir Path directory)
            throws Exception {
        try (var tls = new TestTlsAuthority(directory)) {
            var worker = tls.issue("worker", "worker.example.test", false);
            var endpoint = tls.issue("meta", "localhost", false);
            var ssl = GrpcSslContexts.forServer(endpoint.certificateChain().toFile(), endpoint.privateKey().toFile())
                    .trustManager(tls.root().toFile()).clientAuth(ClientAuth.REQUIRE).build();
            var root = new Root();
            var registry = new Registry();
            var server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(root).addService(registry).build().start();
            try {
                var settings = new MetaDeploymentSettings("localhost", server.getPort(), "localhost",
                        new byte[] {1}, new byte[] {2}, "system/root-directory/v1".getBytes(StandardCharsets.US_ASCII),
                        1, 1, 1, tls.root(), worker.certificateChain(), worker.privateKey(),
                        fingerprint(endpoint.certificateChain()));
                var selected = new MetaDeploymentSettings.WorkerIdentity(
                        settings, fingerprint(worker.certificateChain()));
                verifyRegistration(selected, directory.resolve("admission"), registry);
                assertEquals(1, root.reads.get());
                assertEquals(1, registry.registrations.get());
                assertEquals(2, registry.resolutions.get());
            } finally {
                assertTrue(server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    private static void verifyRegistration(MetaDeploymentSettings.WorkerIdentity selected, Path ledger,
            Registry registry) {
        var process = ProcessIncarnationStore.open(ledger);
        var identity = process.identity();
        var host = new WorkerMetaMembership(selected, process);
        try {
            var request = new WorkerRegistrationRequest("worker-a", "worker.example.test", 8090, 8091, 0,
                    CanonicalProtocolIdentity.PROTOCOL_MAJOR, null, null, "NATIVE",
                    CapabilityInventoryCodec.encode(ActualNativeCatalogue.inventory()),
                    new WorkerExecutionIdentity(identity.ownershipDomainId(), identity.incarnationId()));
            assertThrows(StatusRuntimeException.class, () -> host.register(request, Optional.empty()));
            assertFalse(host.admissionOpen());
            assertThrows(IllegalStateException.class, () -> host.register(request, Optional.empty()));
            assertEquals(TaskAdmissionAuthorityReason.UNAVAILABLE, assertThrows(TaskAdmissionAuthorityException.class,
                    () -> host.verify(TaskAdmissionSealRequest.getDefaultInstance())).reason());
            assertThrows(IllegalStateException.class, () -> process.closeAfterDrain(host::close));
            assertThrows(IllegalStateException.class, () -> process.closeAfterDrain(host::close));
            assertThrows(IllegalStateException.class, () -> ProcessIncarnationStore.open(ledger));
            assertEquals(1, registry.resolutions.get());
            // Only the original receipt can close the pending operation. Its
            // negative outcome cannot make this process Ready.
            var rejected = assertThrows(IllegalStateException.class, host::beginDrain);
            assertTrue(rejected.getMessage().contains("not admitted"));
            assertFalse(host.admissionOpen());
            host.unregisterAfterDrain();
        } finally {
            process.closeAfterDrain(host::close);
        }
        var next = ProcessIncarnationStore.open(ledger);
        try {
            assertTrue(next.isRetired(identity));
        } finally {
            next.closeAfterDrain(() -> {});
        }
    }

    private static String fingerprint(Path certificate) throws Exception {
        try (var input = Files.newInputStream(certificate)) {
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256Hex(leaf.getEncoded());
        }
    }

    private static final class Root extends RootDirectoryReadServiceGrpc.RootDirectoryReadServiceImplBase {
        private final AtomicInteger reads = new AtomicInteger();

        @Override
        public void resolveScopeRoute(ResolveScopeRouteRequest request, StreamObserver<ResolveScopeRouteResponse> out) {
            reads.incrementAndGet();
            if (!"system/worker-registry/v1".equals(request.getScopeId().toStringUtf8())) {
                out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            var route = request.getRootRoute().toBuilder().setScopeId(request.getScopeId());
            var now = Instant.now();
            var selected = ResolvedScopeRoute.newBuilder().setRoute(route)
                    .setRootApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(2))
                    .setGroupMembership(RaftLogId.newBuilder().setTerm(0).setNodeId(0).setIndex(0))
                    .setObservedAt(AnchorInstant.newBuilder()
                            .setEpochSecond(now.getEpochSecond()).setNano(now.getNano()))
                    .setExpiresAt(request.getAbsoluteDeadline());
            out.onNext(ResolveScopeRouteResponse.newBuilder().setRoute(selected).build());
            out.onCompleted();
        }
    }

    private static final class Registry extends WorkerRegistryServiceGrpc.WorkerRegistryServiceImplBase {
        private final AtomicInteger registrations = new AtomicInteger();
        private final AtomicInteger resolutions = new AtomicInteger();
        private volatile WorkerMutationRequest original;

        @Override
        public void mutateWorkerRegistration(WorkerMutationRequest request,
                StreamObserver<WorkerMutationResponse> out) {
            registrations.incrementAndGet();
            original = request;
            out.onError(Status.UNAVAILABLE.asRuntimeException());
        }

        @Override
        public void resolveWorkerOperation(ResolveWorkerOperationRequest request,
                StreamObserver<ResolveWorkerOperationResponse> out) {
            var entered = original;
            if (entered == null || !entered.hasRegister() || !entered.getRoute().equals(request.getRoute())
                    || !entered.getOperationId().equals(request.getOperationId())
                    || !entered.getIntentSha256().equals(request.getIntentSha256())) {
                out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                return;
            }
            if (resolutions.incrementAndGet() == 1) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            var receipt = WorkerMutationReceipt.newBuilder().setOperationId(entered.getOperationId())
                    .setIntentSha256(entered.getIntentSha256()).setAppliedRevision(3)
                    .setAbsoluteDeadline(entered.getAbsoluteDeadline())
                    .setRejected(WorkerMutationRejected.newBuilder().setReason(WorkerMutationRejected.Reason.FENCED));
            out.onNext(ResolveWorkerOperationResponse.newBuilder().setReceipt(receipt).build());
            out.onCompleted();
        }
    }
}
