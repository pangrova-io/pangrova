package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerResponse;
import org.pangrova.protocol.meta.v1.WorkerTelemetryPeerGrant;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.GetWorkerResponse;
import org.pangrova.protocol.meta.v1.ListWorkersRequest;
import org.pangrova.protocol.meta.v1.ListWorkersResponse;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.RegisterWorker;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.meta.v1.WorkerTenantUsage;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationRequest;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationResponse;
import org.pangrova.protocol.meta.v1.StartWorkerList;
import org.pangrova.protocol.meta.v1.WatchWorkersRequest;
import org.pangrova.protocol.meta.v1.WatchWorkersResponse;
import org.pangrova.protocol.meta.v1.WorkerFenced;
import org.pangrova.protocol.meta.v1.WorkerKnownAbsent;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadWorkerExecutionAuthorityRequest;
import org.pangrova.protocol.meta.v1.ReadWorkerExecutionAuthorityResponse;
import org.pangrova.protocol.meta.v1.WorkerExecutionAuthorityObservation;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerListPage;
import org.pangrova.protocol.meta.v1.WorkerMemberApplied;
import org.pangrova.protocol.meta.v1.WorkerMemberObservation;
import org.pangrova.protocol.meta.v1.WorkerMutationReceipt;
import org.pangrova.protocol.meta.v1.WorkerMutationRejected;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationResponse;
import org.pangrova.protocol.meta.v1.WorkerNotAdmitted;
import org.pangrova.protocol.meta.v1.WorkerPointObservation;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerReadCut;
import org.pangrova.protocol.meta.v1.WorkerReceiptAbsent;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerRegistryServiceGrpc;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;
import org.pangrova.protocol.meta.v1.WorkerWatchEvent;
import org.pangrova.protocol.meta.v1.WorkerWatchPage;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Actual local mutual TLS/gRPC transport fixture, not a Rust actor or durable Meta ledger qualification. */
final class RegistryClientTlsTest {
    @TempDir Path temporary;
    private static final ByteString SCOPE = ByteString.copyFromUtf8("system/worker-registry/v1");
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2}, SCOPE.toByteArray(), 1, 1, 1);
    private static final ReadRoute WIRE_ROUTE = MetaWireCodec.encodeRoute(ROUTE);
    private static final ByteString DIGEST = ByteString.copyFrom(new byte[32]);

    private static AnchorInstant at(Instant t) {
        return AnchorInstant.newBuilder().setEpochSecond(t.getEpochSecond()).setNano(t.getNano()).build();
    }
    private static AnchorInstant expires() { return at(Instant.now().plusSeconds(4)); }
    private static RaftLogId log(long index) {
        return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(index).build();
    }
    private static WorkerProcessIdentity identity(String name, int n) {
        return WorkerProcessIdentity.newBuilder().setWorkerId(name)
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                .setIncarnationId("00000000-0000-0000-0000-00000000000" + n).build();
    }
    private static WorkerRegistration registration(String name, int n) {
        // Original wire-shape fixture bytes only. The separate actual full
        // original Native catalogue validates via real Rust authority, not here.
        return WorkerRegistration.newBuilder().setIdentity(identity(name, n)).setHost("worker.example")
                .setHttpPort(8090).setTransportPort(8091).setResultPort(0).setCopyTlsPort(0).setProtocolVersion(2)
                .setCdcIngestSupported(false).setCapabilityInventory(ByteString.copyFrom(new byte[]{8, 2})).build();
    }
    private static WorkerProcessFence fence(WorkerRegistration r) {
        return WorkerProcessFence.newBuilder().setIdentity(r.getIdentity()).setGeneration(1).setFencingToken(1).build();
    }
    private static WorkerReadCut cut(AnchorInstant deadline, long index) {
        Instant now = Instant.now();
        return WorkerReadCut.newBuilder().setRoute(WIRE_ROUTE).setGeneration(1).setActivationVersion(1)
                .setApplied(log(index)).setObservedAt(at(now)).setExpiresAt(deadline).build();
    }
    private static WorkerWatchPosition position(long sequence, long index) {
        return WorkerWatchPosition.newBuilder().setSequence(sequence).setProducingLog(log(index)).build();
    }
    private static WorkerWatchCursor cursor(long applied, long event, long index) {
        return WorkerWatchCursor.newBuilder().setRoute(WIRE_ROUTE).setGeneration(1).setActivationVersion(1)
                .setApplied(log(applied)).setAfter(position(event, index))
                .setSealedToken(ByteString.copyFromUtf8("fixture-seal-" + applied + "-" + event)).build();
    }
    private static WorkerLease lease(WorkerRegistration r, AnchorInstant registered, long revision, long stat,
                                     WorkerLifecycle lifecycle) {
        return lease(r, registered, revision, stat, lifecycle, java.util.Optional.empty());
    }
    private static WorkerLease lease(WorkerRegistration r, AnchorInstant registered, long revision, long stat,
                                     WorkerLifecycle lifecycle, java.util.Optional<String> pool) {
        return lease(r, fence(r), registered, revision, stat, lifecycle, pool);
    }
    private static WorkerLease lease(WorkerRegistration r, WorkerProcessFence fence, AnchorInstant registered,
                                     long revision, long stat, WorkerLifecycle lifecycle,
                                     java.util.Optional<String> pool) {
        return WorkerLease.newBuilder().setFence(fence).setRevision(revision).setRegistrationRevision(stat)
                .setRegistrationRecordSha256(WorkerRegistryIntentCodec.sha256(
                        WorkerRegistryIntentCodec.staticRecord(fence, stat, registered, r, pool)))
                .setLifecycle(lifecycle).setCommittedExpiresAt(at(Instant.now().plusSeconds(30)
                        .truncatedTo(ChronoUnit.MICROS))).build();
    }
    private static WorkerMutationRequest draft(int id) {
        return WorkerMutationRequest.newBuilder().setRoute(WIRE_ROUTE)
                .setOperationId(ByteString.copyFrom(new byte[]{(byte) id})).setAbsoluteDeadline(expires())
                .setRegister(RegisterWorker.newBuilder().setRegistration(registration("a", 2)).setLeaseMillis(20_000))
                .build();
    }
    private static ResolveWorkerOperationRequest resolve(WorkerMutationRequest request) {
        return ResolveWorkerOperationRequest.newBuilder().setRoute(WIRE_ROUTE).setOperationId(request.getOperationId())
                .setIntentSha256(request.getIntentSha256()).setAbsoluteDeadline(expires()).build();
    }
    private static ListWorkersRequest listRequest() {
        return ListWorkersRequest.newBuilder().setRoute(WIRE_ROUTE).setAbsoluteDeadline(expires())
                .setMaxMembers(1).setMaxResponseBytes(1024 * 1024).setFresh(StartWorkerList.newBuilder()).build();
    }
    private static WatchWorkersRequest watchRequest(WorkerWatchCursor cursor) {
        return WatchWorkersRequest.newBuilder().setRoute(WIRE_ROUTE).setAbsoluteDeadline(expires()).setCursor(cursor)
                .setMaxEvents(1).setMaxResponseBytes(1024 * 1024).build();
    }

    private static final class FixtureService extends WorkerRegistryServiceGrpc.WorkerRegistryServiceImplBase {
        final Map<ByteString, WorkerMutationReceipt> receipts = new ConcurrentHashMap<>();
        final AtomicInteger mutations = new AtomicInteger();
        final AtomicInteger resolutions = new AtomicInteger();
        final AtomicInteger registrationMutations = new AtomicInteger();
        final AtomicInteger leaseMutations = new AtomicInteger();
        final AtomicInteger lists = new AtomicInteger();
        final AtomicInteger watches = new AtomicInteger();
        final CountDownLatch watchEntered = new CountDownLatch(1);
        final CountDownLatch watchCancelled = new CountDownLatch(1);
        final AnchorInstant registered = at(Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.MICROS));
        volatile WorkerReadCut listCut;
        volatile boolean loseAck;
        volatile String qualifiedPool;
        volatile String wrongPoolEcho;
        volatile boolean blockRenew;
        final CountDownLatch renewEntered = new CountDownLatch(1);
        final CountDownLatch releaseRenew = new CountDownLatch(1);
        volatile WorkerRegistration memberRegistration;
        volatile WorkerLease memberLease;
        volatile boolean ephemeralResolve;
        volatile boolean wrongListCut;
        volatile boolean missingFencePresence;
        volatile boolean gapWatch;
        volatile boolean blockWatch;
        volatile int cutMode;
        volatile boolean changedStatic;
        volatile boolean wrongStatic;
        volatile boolean allowReplace;
        volatile WorkerProcessFence replacedPredecessor;
        volatile WorkerUnavailable.Reason pointUnavailable;
        volatile GetWorkerRequest lastPoint;
        final AtomicInteger points = new AtomicInteger();
        volatile int telemetryMode;
        volatile boolean pauseTelemetry;
        final CountDownLatch telemetryEntered = new CountDownLatch(1);
        final CountDownLatch releaseTelemetry = new CountDownLatch(1);
        volatile int privateMode;
        final AtomicInteger privateReads = new AtomicInteger();
        final AtomicInteger softReports = new AtomicInteger();
        final AtomicInteger softReads = new AtomicInteger();
        volatile WorkerSoftTelemetry softSample;
        final AnchorInstant softLeaseExpiry = at(Instant.now().plusSeconds(30).truncatedTo(ChronoUnit.MICROS));
        volatile int softReportMode;
        volatile int softReadMode;
        volatile java.util.concurrent.CompletableFuture<Runnable> holdSoftReply;

        @Override
        public void mutateWorkerRegistration(WorkerMutationRequest request,
                StreamObserver<WorkerMutationResponse> out) {
            if (!request.hasRegister() && !request.hasRefresh() && !request.hasReplace()) {
                out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                return;
            }
            registrationMutations.incrementAndGet();
            if (request.hasRefresh() || request.hasReplace() && !allowReplace) {
                // Routing fixture only: a real durable replacement/refresh is qualified by the Meta state machine.
                out.onError(Status.FAILED_PRECONDITION.withDescription("No durable transition in this fixture")
                        .asRuntimeException());
                return;
            }
            applyMutation(request, out);
        }

        @Override
        public void mutateWorker(WorkerMutationRequest request, StreamObserver<WorkerMutationResponse> out) {
            if (!request.hasRenew() && !request.hasMarkReady() && !request.hasBeginDrain() && !request.hasUnregister()) {
                out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                return;
            }
            leaseMutations.incrementAndGet();
            applyMutation(request, out);
        }

        private void applyMutation(WorkerMutationRequest request, StreamObserver<WorkerMutationResponse> out) {
            mutations.incrementAndGet();
            assertEquals(request.getIntentSha256(), WorkerRegistryIntentCodec.intentDigest(request));
            var reg = request.hasRegister() ? request.getRegister().getRegistration()
                    : request.hasReplace() ? request.getReplace().getRegistration() : memberRegistration;
            var next = switch (request.getActionCase()) {
                case REGISTER -> lease(reg, registered, 1, 1, WorkerLifecycle.WORKER_REGISTERED,
                        java.util.Optional.ofNullable(qualifiedPool));
                case REPLACE -> {
                    var expected = request.getReplace().getExpectedPredecessor();
                    replacedPredecessor = expected;
                    long revision = memberLease == null ? 1 : memberLease.getRevision() + 1;
                    var replacement = expected.toBuilder().setIdentity(reg.getIdentity())
                            .setGeneration(expected.getGeneration() + 1)
                            .setFencingToken(expected.getFencingToken() + 1).build();
                    yield lease(reg, replacement, registered, revision, revision,
                            WorkerLifecycle.WORKER_REGISTERED, java.util.Optional.ofNullable(qualifiedPool));
                }
                case MARK_READY -> memberLease.toBuilder().setRevision(memberLease.getRevision() + 1)
                        .setLifecycle(WorkerLifecycle.WORKER_READY).build();
                case RENEW -> memberLease.toBuilder().setRevision(memberLease.getRevision() + 1)
                        .setCommittedExpiresAt(at(Instant.now().plusSeconds(30).truncatedTo(ChronoUnit.MICROS))).build();
                case BEGIN_DRAIN -> memberLease.toBuilder().setRevision(memberLease.getRevision() + 1)
                        .setLifecycle(WorkerLifecycle.WORKER_DRAINING).build();
                case UNREGISTER -> memberLease.toBuilder().setRevision(memberLease.getRevision() + 1)
                        .setLifecycle(WorkerLifecycle.WORKER_RETIRED).build();
                default -> throw new IllegalArgumentException("fixture action outside test");
            };
            memberRegistration = reg;
            memberLease = next;
            var member = WorkerMemberApplied.newBuilder().setRegisteredAt(registered)
                    .setRegistrationPayloadSha256(WorkerRegistryIntentCodec.sha256(
                            WorkerRegistryIntentCodec.registrationPayload(reg)))
                    .setLease(next);
            if (qualifiedPool != null) {
                member.setQualifiedWorkerPoolId(wrongPoolEcho == null ? qualifiedPool : wrongPoolEcho);
            }
            var receipt = WorkerMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setAppliedRevision(next.getRevision())
                    .setAbsoluteDeadline(request.getAbsoluteDeadline()).setMember(member).build();
            receipts.putIfAbsent(request.getOperationId(), receipt);
            if (blockRenew && request.hasRenew()) {
                renewEntered.countDown();
                try {
                    if (!releaseRenew.await(3, TimeUnit.SECONDS)) throw new IllegalStateException("fixture timeout");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(failure);
                }
            }
            if (loseAck) {
                out.onError(Status.UNAVAILABLE.withDescription("fixture lost response after receipt").asRuntimeException());
            } else {
                out.onNext(WorkerMutationResponse.newBuilder().setReceipt(receipt).build());
                out.onCompleted();
            }
        }

        @Override
        public void resolveWorkerOperation(ResolveWorkerOperationRequest request,
                                           StreamObserver<ResolveWorkerOperationResponse> out) {
            resolutions.incrementAndGet();
            var receipt = receipts.get(request.getOperationId());
            var response = ResolveWorkerOperationResponse.newBuilder();
            if (receipt != null && ephemeralResolve) {
                response.setReceipt(receipt.toBuilder().setNotAdmitted(WorkerNotAdmitted.newBuilder()));
            } else if (receipt != null) {
                response.setReceipt(receipt);
            } else if (request.getOperationId().equals(ByteString.copyFrom(new byte[]{9}))) {
                // Actual archive service not qualified here: uncertainty stays explicit.
                response.setUnavailable(WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.UNAVAILABLE));
            } else {
                response.setAbsent(WorkerReceiptAbsent.newBuilder().setCut(cut(request.getAbsoluteDeadline(), 10))
                        .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256()));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        private WorkerReadCut observedCut(AnchorInstant deadline, long index) {
            var selected = cut(deadline, index).toBuilder();
            Instant now = Instant.now();
            if (cutMode == 1) selected.setObservedAt(at(now.minusSeconds(2))).setExpiresAt(at(now.minusSeconds(1)));
            if (cutMode == 2) selected.setObservedAt(at(now.plusSeconds(1)));
            if (cutMode == 3) selected.setExpiresAt(at(now.plusMillis(750)));
            return selected.build();
        }

        @Override
        public void verifyWorkerTelemetryPeer(VerifyWorkerTelemetryPeerRequest request,
                                              StreamObserver<VerifyWorkerTelemetryPeerResponse> out) {
            if (pauseTelemetry) {
                telemetryEntered.countDown();
                try {
                    if (!releaseTelemetry.await(4, TimeUnit.SECONDS)) throw new IllegalStateException("Timed out");
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(stopped);
                }
            }
            var response = VerifyWorkerTelemetryPeerResponse.newBuilder();
            if (telemetryMode == 5) {
                response.setUnavailable(WorkerUnavailable.newBuilder()
                        .setReason(WorkerUnavailable.Reason.PERMISSION_DENIED));
            } else {
                var ready = lease(registration("a", telemetryMode == 2 ? 3 : 2), registered,
                        8, 1, telemetryMode == 3 ? WorkerLifecycle.WORKER_DRAINING : WorkerLifecycle.WORKER_READY);
                if (telemetryMode == 4) {
                    ready = ready.toBuilder().setCommittedExpiresAt(at(Instant.now().minusMillis(5))).build();
                }
                response.setGrant(WorkerTelemetryPeerGrant.newBuilder().setCut(cut(request.getAbsoluteDeadline(), 10))
                        .setLease(ready).setOriginalLeafSha256(telemetryMode == 1
                                ? ByteString.copyFrom(new byte[32]) : request.getOriginalLeafSha256())
                        .setRootAuthorityEpoch(2).setRootApplied(log(12))
                        .setRootEnrollmentRevision(telemetryMode == 6 ? 13 : 11));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void verifyWorkerPrivatePeer(org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest request,
                StreamObserver<org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerResponse> out) {
            privateReads.incrementAndGet();
            var response = org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerResponse.newBuilder();
            if (privateMode == 5) {
                response.setUnavailable(WorkerUnavailable.newBuilder()
                        .setReason(WorkerUnavailable.Reason.PERMISSION_DENIED));
            } else {
                var ready = lease(registration("a", privateMode == 2 ? 3 : 2), registered, 8, 1,
                        privateMode == 3 ? WorkerLifecycle.WORKER_DRAINING : WorkerLifecycle.WORKER_READY);
                if (privateMode == 4) {
                    ready = ready.toBuilder().setCommittedExpiresAt(at(Instant.now().minusMillis(5))).build();
                }
                var selectedCut = cut(request.getAbsoluteDeadline(), 10);
                if (privateMode == 10) {
                    selectedCut = selectedCut.toBuilder().setObservedAt(at(Instant.now().plusSeconds(1))).build();
                }
                response.setObservation(org.pangrova.protocol.meta.v1.WorkerPrivatePeerObservation.newBuilder()
                        .setCut(selectedCut).setLease(ready)
                        .setOriginalLeafSha256(privateMode == 1 ? DIGEST : request.getOriginalLeafSha256())
                        .setRootAuthorityEpoch(2).setRootApplied(log(12))
                        .setRootEnrollmentRevision(privateMode == 6 ? 13 : 11)
                        .setCapabilityInventorySha256(privateMode == 9 ? DIGEST
                                : WorkerRegistryIntentCodec.sha256(registration("a", 2).getCapabilityInventory()))
                        .setCoordinator(privateMode == 7 ? privateCoordinator().toBuilder().setToken(2).build()
                                : privateCoordinator())
                        .setPurposeValue(privateMode == 8 ? 2 : request.getPurposeValue()));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void reportWorkerSoftTelemetry(ReportWorkerSoftTelemetryRequest request,
                StreamObserver<ReportWorkerSoftTelemetryResponse> out) {
            softReports.incrementAndGet();
            var response = ReportWorkerSoftTelemetryResponse.newBuilder();
            if (softReportMode == 1) {
                response.setUnavailable(WorkerUnavailable.newBuilder()
                        .setReason(WorkerUnavailable.Reason.PERMISSION_DENIED));
            } else if (softReportMode == 2) {
                out.onError(Status.UNAVAILABLE.withDescription("fixture advisory failure").asRuntimeException());
                return;
            } else {
                softSample = request.getSample();
                response.setAccepted(org.pangrova.protocol.meta.v1.WorkerSoftTelemetryAccepted.getDefaultInstance());
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void readWorkerSoftTelemetry(ReadWorkerSoftTelemetryRequest request,
                StreamObserver<ReadWorkerSoftTelemetryResponse> out) {
            softReads.incrementAndGet();
            var response = ReadWorkerSoftTelemetryResponse.newBuilder();
            var cut = cut(request.getAbsoluteDeadline(), 10);
            if (softReadMode == 1) {
                response.setUnavailable(WorkerUnavailable.newBuilder()
                        .setReason(WorkerUnavailable.Reason.UNAVAILABLE));
            } else if (softReadMode == 2 || softSample == null) {
                response.setAbsent(org.pangrova.protocol.meta.v1.WorkerSoftTelemetryAbsent.newBuilder()
                        .setCut(cut).setWorkerId(request.getWorkerId()));
            } else {
                var r = registration(request.getWorkerId(), 2);
                var ready = lease(r, registered, 8, 1, WorkerLifecycle.WORKER_READY).toBuilder()
                        .setCommittedExpiresAt(softLeaseExpiry).build();
                if (softReadMode == 3) {
                    r = registration("foreign", 2);
                    ready = lease(r, registered, 8, 1, WorkerLifecycle.WORKER_READY);
                } else if (softReadMode == 4) {
                    ready = ready.toBuilder().setCommittedExpiresAt(at(Instant.now().minusMillis(5))).build();
                } else if (softReadMode == 5) {
                    ready = ready.toBuilder().setLifecycle(WorkerLifecycle.WORKER_DRAINING).build();
                }
                var observation = org.pangrova.protocol.meta.v1.WorkerSoftTelemetryObservation.newBuilder()
                        .setCut(softReadMode == 6 ? cut.toBuilder().setObservedAt(at(Instant.now().minusSeconds(2))).build() : cut)
                        .setLease(ready).setWorkerId(request.getWorkerId()).setSample(softSample);
                if (softReadMode == 7) {
                    observation.setSample(softSample.toBuilder().setCpuUtilization(Double.NaN).build());
                }
                if (softReadMode == 8) {
                    observation.setWorkerId("foreign");
                }
                response.setObservation(observation);
            }
            var held = holdSoftReply;
            var reply = response.build();
            if (held != null) {
                held.complete(() -> {
                    out.onNext(reply);
                    out.onCompleted();
                });
                return;
            }
            out.onNext(reply);
            out.onCompleted();
        }

        @Override
        public void getWorker(GetWorkerRequest request, StreamObserver<GetWorkerResponse> out) {
            points.incrementAndGet();
            lastPoint = request;
            if (pointUnavailable != null) {
                out.onNext(GetWorkerResponse.newBuilder().setUnavailable(
                        WorkerUnavailable.newBuilder().setReason(pointUnavailable)).build());
                out.onCompleted();
                return;
            }
            var observation = WorkerPointObservation.newBuilder().setCut(
                    observedCut(request.getAbsoluteDeadline(), changedStatic ? 12 : 10))
                    .setWorkerId(request.getWorkerId());
            if (changedStatic && request.hasExpected()) {
                var r = registration("a", 2).toBuilder().setHost(wrongStatic ? "wrong.example" : "next.example").build();
                observation.setMember(WorkerMemberObservation.newBuilder().setTransportFenced(false).setRegistration(r)
                        .setRegisteredAt(registered).setLease(lease(r, registered, 12, 11, WorkerLifecycle.WORKER_DRAINING)));
            } else if (request.hasExpected()) {
                observation.setFenced(WorkerFenced.newBuilder().setExpected(request.getExpected()));
            } else if (memberRegistration != null && memberLease != null) {
                var current = WorkerMemberObservation.newBuilder().setTransportFenced(false)
                        .setRegistration(memberRegistration).setRegisteredAt(registered).setLease(memberLease);
                if (qualifiedPool != null) {
                    current.setQualifiedWorkerPoolId(qualifiedPool);
                }
                observation.setMember(current);
            } else {
                observation.setAbsent(WorkerKnownAbsent.newBuilder());
            }
            out.onNext(GetWorkerResponse.newBuilder().setObservation(observation).build());
            out.onCompleted();
        }

        @Override
        public void listWorkers(ListWorkersRequest request, StreamObserver<ListWorkersResponse> out) {
            lists.incrementAndGet();
            var page = WorkerListPage.newBuilder();
            if (request.hasFresh()) {
                listCut = observedCut(request.getAbsoluteDeadline(), 10);
                var r = registration("a", 2);
                page.setCut(listCut).addMembers(WorkerMemberObservation.newBuilder().setTransportFenced(false).setRegistration(r)
                        .setRegisteredAt(registered).setLease(lease(r, registered, 8, 1, WorkerLifecycle.WORKER_READY)
                                .toBuilder().setCommittedExpiresAt(softLeaseExpiry)))
                        .setNextPageToken(ByteString.copyFromUtf8("fixture-page-2"));
            } else {
                assertEquals(ByteString.copyFromUtf8("fixture-page-2"), request.getPageToken());
                var r = registration("b", 3);
                page.setCut(wrongListCut ? listCut.toBuilder().setApplied(log(11)).build() : listCut)
                        .addMembers(WorkerMemberObservation.newBuilder().setTransportFenced(false).setRegistration(r).setRegisteredAt(registered)
                                .setLease(lease(r, registered, 9, 2, WorkerLifecycle.WORKER_READY)))
                        .setCompleteWatchCursor(cursor(wrongListCut ? 11 : 10, 2, 9));
            }
            if (missingFencePresence) {
                for (int i = 0; i < page.getMembersCount(); i++) {
                    page.getMembersBuilder(i).clearTransportFenced();
                }
            }
            out.onNext(ListWorkersResponse.newBuilder().setPage(page).build());
            out.onCompleted();
        }

        @Override
        public void watchWorkers(WatchWorkersRequest request, StreamObserver<WatchWorkersResponse> out) {
            watches.incrementAndGet();
            if (blockWatch) {
                ((ServerCallStreamObserver<WatchWorkersResponse>) out).setOnCancelHandler(watchCancelled::countDown);
                watchEntered.countDown();
                return;
            }
            var cut = observedCut(request.getAbsoluteDeadline(), 12);
            var r = registration("a", 2);
            if (changedStatic) r = r.toBuilder().setHost("next.example").build();
            var first = WorkerWatchEvent.newBuilder().setTransportFenced(false).setPosition(position(gapWatch ? 4 : 3, 11))
                    .setLease(lease(r, registered, 11, changedStatic ? 11 : 1,
                            changedStatic ? WorkerLifecycle.WORKER_REGISTERED : WorkerLifecycle.WORKER_READY))
                    .setRegistrationChanged(changedStatic);
            out.onNext(WatchWorkersResponse.newBuilder().setPage(WorkerWatchPage.newBuilder().setCut(cut)
                    .addEvents(first).setNext(cursor(11, gapWatch ? 4 : 3, 11)).setHasMore(true)).build());
            if (!gapWatch) {
                var second = WorkerWatchEvent.newBuilder().setTransportFenced(false).setPosition(position(4, 12))
                        .setLease(lease(r, registered, 12, changedStatic ? 11 : 1, WorkerLifecycle.WORKER_DRAINING))
                        .setRegistrationChanged(false);
                out.onNext(WatchWorkersResponse.newBuilder().setPage(WorkerWatchPage.newBuilder().setCut(cut)
                        .addEvents(second).setNext(cursor(12, 4, 12)).setHasMore(false)).build());
            }
            out.onCompleted();
        }
    }

    private static final class RootFixture extends org.pangrova.protocol.meta.v1.RootDirectoryReadServiceGrpc.RootDirectoryReadServiceImplBase {
        final AtomicInteger reads = new AtomicInteger();

        @Override public void resolveScopeRoute(org.pangrova.protocol.meta.v1.ResolveScopeRouteRequest request,
                StreamObserver<org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse> out) {
            reads.incrementAndGet();
            var scope = request.getScopeId();
            if (!scope.equals(SCOPE)) {
                out.onNext(org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse.newBuilder()
                        .setUnavailable(org.pangrova.protocol.meta.v1.WorkerUnavailable.newBuilder()
                                .setReason(org.pangrova.protocol.meta.v1.WorkerUnavailable.Reason.PERMISSION_DENIED)).build());
                out.onCompleted();
                return;
            }
            var route = WIRE_ROUTE.toBuilder().setScopeId(scope).build();
            var selected = org.pangrova.protocol.meta.v1.ResolvedScopeRoute.newBuilder().setRoute(route)
                    .setRootApplied(log(12)).setGroupMembership(RaftLogId.newBuilder().setTerm(0).setNodeId(0).setIndex(0))
                    .setObservedAt(at(Instant.now().minusMillis(10))).setExpiresAt(request.getAbsoluteDeadline());
            out.onNext(org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse.newBuilder().setRoute(selected).build());
            out.onCompleted();
        }
    }

    // Real local mTLS typed transport. The fixture is not a Rust selected state or authorization oracle.
    private static final class ExecutionProofFixture extends ExecutionOwnerServiceGrpc.ExecutionOwnerServiceImplBase {
        final AtomicInteger reads = new AtomicInteger();
        volatile WorkerLease ready;
        volatile Runnable beforeReply = () -> {};
        volatile int malformed;

        @Override public void readWorkerExecutionAuthority(ReadWorkerExecutionAuthorityRequest request,
                StreamObserver<ReadWorkerExecutionAuthorityResponse> out) {
            reads.incrementAndGet();
            assertEquals(request.getAttemptSha256(), ByteString.copyFrom(
                    org.pangrova.common.crypto.Sha256Digests.sha256().digest(request.getCanonicalAttemptBody().toByteArray())));
            if (malformed >= 10) {
                var failure = ReadWorkerExecutionAuthorityResponse.newBuilder();
                if (malformed != 40) {
                    failure.setUnavailable(org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable.newBuilder()
                            .setReasonValue(malformed - 10));
                }
                out.onNext(failure.build());
                out.onCompleted();
                return;
            }
            var worker = ready.getFence();
            var observation = WorkerExecutionAuthorityObservation.newBuilder()
                    .setRootRoute(request.getRootRoute()).setWorkerRegistryRoute(request.getWorkerRegistryRoute())
                    .setSelectedSourceRoute(WIRE_ROUTE.toBuilder().setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1")))
                    .setSelectedExecutionRoute(WIRE_ROUTE.toBuilder().setScopeId(ByteString.copyFromUtf8("system/execution-owner/v1"))
                            .setAuthorityEpoch(request.getOriginalControlEpoch()))
                    .setApplied(log(40)).setObservedAt(at(Instant.now().minusMillis(1)))
                    .setExpiresAt(at(Instant.now().plusMillis(1000))).setTaskRevision(20)
                    .setWorkerEnrollmentRevision(1).setWorkerRegistrationRevision(ready.getRegistrationRevision())
                    .setSelectedWorker(worker).setAttemptSha256(request.getAttemptSha256())
                    .setOriginalRequestSha256(request.getOriginalRequestSha256()).setAdmissionSealSha256(request.getAdmissionSealSha256())
                    .setOriginalControlEpoch(request.getOriginalControlEpoch());
            if (!request.getQualityReadApproval().isEmpty()) {
                assertTrue(request.getTableFreeApproval().isEmpty());
                assertTrue(request.getIcebergReadApproval().isEmpty());
                var digest = WorkerRegistryIntentCodec.sha256(request.getQualityReadApproval());
                observation.setQualityReadApprovalSha256(digest);
            }
            switch (malformed) {
                case 1 -> observation.setSelectedWorker(worker.toBuilder().setFencingToken(worker.getFencingToken() + 1));
                case 2 -> observation.setTaskRevision(41);
                case 3 -> observation.setWorkerEnrollmentRevision(41);
                case 4 -> observation.setExpiresAt(at(Instant.now().plusSeconds(60)));
                case 5 -> observation.setOriginalControlEpoch(request.getOriginalControlEpoch() + 1);
                case 6 -> observation.clearQualityReadApprovalSha256();
                case 7 -> observation.setQualityReadApprovalSha256(ByteString.copyFromUtf8("z".repeat(32)));
                case 8 -> observation.setIcebergReadApprovalSha256(observation.getQualityReadApprovalSha256());
                case 9 -> observation.setTableFreeApprovalSha256(observation.getQualityReadApprovalSha256());
                default -> { }
            }
            beforeReply.run();
            out.onNext(ReadWorkerExecutionAuthorityResponse.newBuilder().setObservation(observation).build());
            out.onCompleted();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final FixtureService service = new FixtureService();
        final RootFixture root = new RootFixture();
        final ExecutionProofFixture taskProof = new ExecutionProofFixture();

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).addService(root).addService(taskProof).build().start();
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

    @Test void reciprocalCanonicalPoolStaticDigestMatchesActualRustEncoder() {
        var reg = registration("a", 2);
        var bytes = WorkerRegistryIntentCodec.staticRecord(fence(reg), 1, at(Instant.ofEpochSecond(1)), reg,
                java.util.Optional.of("gpu/生产-🟢"));
        assertEquals("2002a452c11eb746e0ad6ff32cfb27a7740fc1c068a63569f8bc27510b927759",
                java.util.HexFormat.of().formatHex(WorkerRegistryIntentCodec.sha256(bytes).toByteArray()));
    }

    @Test void originalAdminPoolEchoBindsStaticDigestAndCannotChangeOnRenew() throws Exception {
        try (var f = new Fixture()) {
            f.service.qualifiedPool = "gpu/生产-🟢";
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            var registeredLease = session.register(java.util.Optional.empty(), Instant.now().plusSeconds(4));
            assertEquals(WorkerRegistryIntentCodec.sha256(WorkerRegistryIntentCodec.staticRecord(
                    registeredLease.getFence(), registeredLease.getRegistrationRevision(), f.service.registered,
                    registration("a", 2), java.util.Optional.of(f.service.qualifiedPool))),
                    registeredLease.getRegistrationRecordSha256());
            session.markReady(Instant.now().plusSeconds(4));
            assertTrue(session.admissionOpen());
            f.service.wrongPoolEcho = "other";
            assertThrows(IllegalStateException.class, () -> session.renew(Instant.now().plusSeconds(4)));
            assertFalse(session.admissionOpen());
            assertTrue(session.unresolved());
            assertFalse(session.terminal());
        }
        try (var f = new Fixture()) {
            f.service.qualifiedPool = "original";
            f.service.wrongPoolEcho = "foreign";
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                    session.register(java.util.Optional.empty(), Instant.now().plusSeconds(4))).getStatus().getCode());
            assertFalse(session.admissionOpen());
        }
        assertTrue(WorkerRegistryIntentCodec.qualifiedPool(true, "🟢".repeat(255)).isPresent());
        assertTrue(WorkerRegistryIntentCodec.qualifiedPool(true, "\u001c").isPresent());
        for (String invalid : java.util.List.of("", "\u0085\u00a0\u3000", "🟢".repeat(256), "x\0y", "\ud800", "\udc00")) {
            assertThrows(IllegalArgumentException.class, () ->
                    WorkerRegistryIntentCodec.qualifiedPool(true, invalid));
        }
    }

    @Test void missingTransportFencePresenceCannotPublishASelectedList() throws Exception {
        try (var f = new Fixture()) {
            f.service.missingFencePresence = true;
            try (var list = f.client.listWorkers(ROUTE, listRequest(), 4)) {
                assertEquals(Status.Code.DATA_LOSS,
                        assertThrows(StatusRuntimeException.class, list::nextPage).getStatus().getCode());
            }
        }
    }

    @Test void registrationAndHardLeaseUseSeparateBoundedMethodsOnSameAuthenticatedChannel() throws Exception {
        try (var f = new Fixture()) {
            var request = f.client.prepareWorkerMutation(ROUTE, draft(42));
            var raw = WorkerRegistryServiceGrpc.newBlockingStub(f.client.channel())
                    .withDeadlineAfter(4, TimeUnit.SECONDS);
            assertEquals(Status.Code.INVALID_ARGUMENT,
                    assertThrows(StatusRuntimeException.class, () -> raw.mutateWorker(request)).getStatus().getCode());
            assertEquals(0, f.service.mutations.get());
            var original = f.client.mutateWorker(ROUTE, request).getReceipt().getMember().getLease();
            assertEquals(1, f.service.registrationMutations.get());
            var renew = f.client.prepareWorkerMutation(ROUTE, WorkerMutationRequest.newBuilder()
                    .setRoute(WIRE_ROUTE).setOperationId(ByteString.copyFromUtf8("split-renew")).setAbsoluteDeadline(expires())
                    .setRenew(org.pangrova.protocol.meta.v1.RenewWorker.newBuilder()
                            .setExpected(original.getFence()).setLeaseMillis(20_000)).build());
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                    () -> raw.mutateWorkerRegistration(renew)).getStatus().getCode());
            assertEquals(1, f.service.mutations.get());
            assertEquals(original.getFence(), f.client.mutateWorker(ROUTE, renew).getReceipt().getMember().getLease().getFence());
            assertEquals(1, f.service.leaseMutations.get());
            assertEquals(2, f.service.mutations.get());
            var refresh = f.client.prepareWorkerMutation(ROUTE, WorkerMutationRequest.newBuilder()
                    .setRoute(WIRE_ROUTE).setOperationId(ByteString.copyFromUtf8("split-refresh"))
                    .setAbsoluteDeadline(expires()).setRefresh(org.pangrova.protocol.meta.v1.RefreshWorker.newBuilder()
                            .setExpected(original.getFence()).setRegistration(registration("a", 2)).setLeaseMillis(20_000))
                    .build());
            var replace = f.client.prepareWorkerMutation(ROUTE, WorkerMutationRequest.newBuilder()
                    .setRoute(WIRE_ROUTE).setOperationId(ByteString.copyFromUtf8("split-replace"))
                    .setAbsoluteDeadline(expires()).setReplace(org.pangrova.protocol.meta.v1.ReplaceWorker.newBuilder()
                            .setExpectedPredecessor(original.getFence()).setRegistration(registration("a", 3))
                            .setLeaseMillis(20_000)).build());
            for (var staticChange : java.util.List.of(refresh, replace)) {
                assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                        () -> raw.mutateWorker(staticChange)).getStatus().getCode());
                assertEquals(Status.Code.FAILED_PRECONDITION, assertThrows(StatusRuntimeException.class,
                        () -> f.client.mutateWorker(ROUTE, staticChange)).getStatus().getCode());
            }
            assertEquals(3, f.service.registrationMutations.get());
            assertEquals(2, f.service.mutations.get());
        }
    }

    @Test void lostResponseResolvesOnlyOriginalExactReceiptAndExplicitAbsentOrUnavailable() throws Exception {
        try (var f = new Fixture()) {
            var request = f.client.prepareWorkerMutation(ROUTE, draft(1));
            f.service.loseAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> f.client.mutateWorker(ROUTE, request)).getStatus().getCode());
            assertEquals(1, f.service.mutations.get()); // no implicit retry after unknown
            var actual = f.client.resolveWorkerOperation(ROUTE, resolve(request));
            assertEquals(f.service.receipts.get(request.getOperationId()), actual.getReceipt());
            assertEquals(request.getAbsoluteDeadline(), actual.getReceipt().getAbsoluteDeadline());
            var missing = resolve(request).toBuilder().setOperationId(ByteString.copyFrom(new byte[]{8})).build();
            assertTrue(f.client.resolveWorkerOperation(ROUTE, missing).hasAbsent());
            var archive = missing.toBuilder().setOperationId(ByteString.copyFrom(new byte[]{9})).build();
            assertTrue(f.client.resolveWorkerOperation(ROUTE, archive).hasUnavailable());
            var wrong = resolve(request).toBuilder().setIntentSha256(DIGEST).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> f.client.resolveWorkerOperation(ROUTE, wrong)).getStatus().getCode());
            f.service.ephemeralResolve = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> f.client.resolveWorkerOperation(ROUTE, resolve(request))).getStatus().getCode());
            assertEquals(1, f.service.mutations.get());
        }
    }

    @Test void actualFixedListAndAcknowledgedWatchAcrossOneSelectedTlsChannel() throws Exception {
        try (var f = new Fixture()) {
            var point = GetWorkerRequest.newBuilder().setRoute(WIRE_ROUTE).setWorkerId("a")
                    .setAbsoluteDeadline(expires()).setExpected(fence(registration("a", 2))).build();
            assertTrue(f.client.getWorker(ROUTE, point).getObservation().hasFenced());
            WorkerWatchCursor cursor;
            try (var list = f.client.listWorkers(ROUTE, listRequest(), 4)) {
                var first = list.nextPage().getPage();
                assertTrue(first.hasNextPageToken());
                var second = list.nextPage().getPage();
                assertEquals(first.getCut(), second.getCut());
                cursor = second.getCompleteWatchCursor();
                assertThrows(IllegalStateException.class, list::nextPage);
            }
            assertEquals(2, f.service.lists.get());
            try (var watch = f.client.watchWorkers(ROUTE, watchRequest(cursor))) {
                var first = watch.nextPage().getPage();
                assertTrue(first.getHasMore());
                assertEquals(cursor, watch.lastApplied());
                assertThrows(IllegalStateException.class, watch::nextPage);
                watch.acknowledge(first.getNext());
                var last = watch.nextPage().getPage();
                assertFalse(last.getHasMore());
                watch.acknowledge(last.getNext());
                assertEquals(last.getNext(), watch.lastApplied());
                assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                        watch::nextPage).getStatus().getCode());
            }
            assertEquals(1, f.service.watches.get());
        }
    }

    @Test void changedListCutAndWatchGapFailClosedBeforeCursorAdvance() throws Exception {
        try (var f = new Fixture()) {
            f.service.wrongListCut = true;
            try (var list = f.client.listWorkers(ROUTE, listRequest(), 4)) {
                list.nextPage();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        list::nextPage).getStatus().getCode());
            }
            assertEquals(2, f.service.lists.get());
            f.service.gapWatch = true;
            var prior = cursor(10, 2, 9);
            try (var watch = f.client.watchWorkers(ROUTE, watchRequest(prior))) {
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        watch::nextPage).getStatus().getCode());
                assertEquals(prior, watch.lastApplied());
            }
            assertEquals(1, f.service.watches.get());
        }
    }

    @Test void expiredAndFutureCutsNeverPublishAndExpiredWatchCannotAdvance() throws Exception {
        try (var f = new Fixture()) {
            var prior = cursor(10, 2, 9);
            for (int mode : new int[]{1, 2}) {
                f.service.cutMode = mode;
                var point = GetWorkerRequest.newBuilder().setRoute(WIRE_ROUTE).setWorkerId("a")
                        .setAbsoluteDeadline(expires()).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> f.client.getWorker(ROUTE, point)).getStatus().getCode());
                try (var list = f.client.listWorkers(ROUTE, listRequest(), 4)) {
                    assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                            list::nextPage).getStatus().getCode());
                }
                try (var watch = f.client.watchWorkers(ROUTE, watchRequest(prior))) {
                    assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                            watch::nextPage).getStatus().getCode());
                    assertEquals(prior, watch.lastApplied());
                }
            }
            f.service.cutMode = 3;
            try (var watch = f.client.watchWorkers(ROUTE, watchRequest(prior))) {
                var first = watch.nextPage().getPage();
                assertFalse(new CountDownLatch(1).await(850, TimeUnit.MILLISECONDS));
                assertThrows(RuntimeException.class, () -> watch.acknowledge(first.getNext()));
                assertEquals(prior, watch.lastApplied());
            }
        }
    }

    @Test void actualDiscoveryUsesCompleteListAndExactStaticReopenOrInvalidates() throws Exception {
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(3))) {
            var before = discovery.resync(Instant.now().plusSeconds(4));
            assertEquals(2, before.members().size());
            assertEquals("worker.example", before.members().get("a").registration().registration().getHost());
            f.service.changedStatic = true;
            var after = discovery.follow(Instant.now().plusSeconds(4));
            assertEquals(2, after.members().size());
            assertEquals("next.example", after.members().get("a").registration().registration().getHost());
            assertEquals(WorkerRegistryWatchProjection.Lifecycle.DRAINING, after.members().get("a").lease().lifecycle());
            assertEquals(1, f.service.points.get());
        }
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(3))) {
            discovery.resync(Instant.now().plusSeconds(4));
            f.service.changedStatic = true;
            f.service.wrongStatic = true;
            assertThrows(RuntimeException.class, () -> discovery.follow(Instant.now().plusSeconds(4)));
            assertTrue(discovery.selected().isEmpty());
        }
    }

    @Test void closedDiscoveryCannotRepublishFromBlockedWatch() throws Exception {
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(3))) {
            discovery.resync(Instant.now().plusSeconds(4));
            f.service.blockWatch = true;
            var executor = Executors.newSingleThreadExecutor();
            try {
                var result = executor.submit(() -> assertThrows(RuntimeException.class,
                        () -> discovery.follow(Instant.now().plusSeconds(4))));
                assertTrue(f.service.watchEntered.await(2, TimeUnit.SECONDS));
                discovery.close();
                assertTrue(f.service.watchCancelled.await(2, TimeUnit.SECONDS));
                assertNotNull(result.get(2, TimeUnit.SECONDS));
                assertTrue(discovery.selected().isEmpty());
                assertThrows(IllegalStateException.class, () -> discovery.resync(Instant.now().plusSeconds(4)));
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test void expiredWorkerRegistrationDoesNotReserveAnUnsentOperation() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                    () -> session.register(Optional.empty(), Instant.now().minusSeconds(1))).getStatus().getCode());
            assertEquals(0, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
            assertFalse(session.unresolved());
            assertTrue(session.current().isEmpty());
            assertEquals(WorkerLifecycle.WORKER_REGISTERED,
                    session.register(Optional.empty(), Instant.now().plusSeconds(4)).getLifecycle());
            assertEquals(1, f.service.mutations.get());
        }
    }

    @Test void disconnectedRenewalConsumesOnlyItsOriginalPreDispatchBudget() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            session.register(Optional.empty(), Instant.now().plusSeconds(4));
            var ready = session.markReady(Instant.now().plusSeconds(4));
            var channel = (io.grpc.ManagedChannel) f.client.channel();
            var disconnected = new java.util.concurrent.CountDownLatch(1);
            channel.notifyWhenStateChanged(io.grpc.ConnectivityState.READY, disconnected::countDown);
            assertTrue(f.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(disconnected.await(5, TimeUnit.SECONDS));
            assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                    () -> session.renew(Instant.now().plusMillis(300))).getStatus().getCode());
            assertFalse(session.unresolved());
            assertEquals(ready, session.admissionReadyLease().orElseThrow());
        }
    }

    @Test void disconnectedRetirementKeepsTheOriginalLease() throws Exception {
        disconnectedRetirement(false);
    }

    @Test void disconnectedUnregisterRetainsTheDrainingLease() throws Exception {
        disconnectedRetirement(true);
    }

    private void disconnectedRetirement(boolean unregister) throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            session.register(Optional.empty(), Instant.now().plusSeconds(4));
            var ready = session.markReady(Instant.now().plusSeconds(4));
            var current = unregister ? session.beginDrain(Instant.now().plusSeconds(4)) : ready;
            var channel = (io.grpc.ManagedChannel) f.client.channel();
            var disconnected = new java.util.concurrent.CountDownLatch(1);
            channel.notifyWhenStateChanged(io.grpc.ConnectivityState.READY, disconnected::countDown);
            assertTrue(f.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(disconnected.await(5, TimeUnit.SECONDS));
            assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                    () -> {
                        var deadline = Instant.now().plusMillis(300);
                        if (unregister) session.unregister(deadline);
                        else session.beginDrain(deadline);
                    }).getStatus().getCode());
            assertFalse(session.unresolved());
            assertFalse(session.terminal());
            assertEquals(current, session.current().orElseThrow());
            assertEquals(unregister ? 3 : 2, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
        }
    }

    @Test void expiredWorkerRenewalPreservesReadyUntilAnActualDispatch() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            session.register(Optional.empty(), Instant.now().plusSeconds(4));
            var ready = session.markReady(Instant.now().plusSeconds(4));
            assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                    () -> session.renew(Instant.now().minusSeconds(1))).getStatus().getCode());
            assertEquals(2, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
            assertFalse(session.unresolved());
            assertEquals(ready, session.admissionReadyLease().orElseThrow());

            var renewed = session.renew(Instant.now().plusSeconds(4));
            assertTrue(renewed.getRevision() > ready.getRevision());
            assertEquals(renewed, session.admissionReadyLease().orElseThrow());
            f.service.loseAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.renew(Instant.now().plusSeconds(4))).getStatus().getCode());
            assertTrue(session.unresolved());
            assertFalse(session.admissionOpen());
            assertThrows(IllegalStateException.class, () -> session.renew(Instant.now().plusSeconds(4)));
            var resolved = session.resolvePending(Instant.now().plusSeconds(4)).orElseThrow();
            assertEquals(f.service.memberLease, resolved);
            assertTrue(resolved.getRevision() > renewed.getRevision());
            assertEquals(resolved, session.admissionReadyLease().orElseThrow());
            assertEquals(4, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void contradictoryRenewalStaysPendingUntilAnExactReceiptOrFence(boolean fenced) throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            session.register(Optional.empty(), Instant.now().plusSeconds(4));
            var ready = session.markReady(Instant.now().plusSeconds(4));
            f.service.loseAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.renew(Instant.now().plusSeconds(4))).getStatus().getCode());
            var saved = f.service.receipts.values().stream()
                    .filter(receipt -> receipt.getMember().getLease().equals(f.service.memberLease))
                    .findFirst().orElseThrow();
            var operation = saved.getOperationId();
            // The response is internally consistent and binds the exact operation.
            // Only the session knows this revision was already used for Ready.
            var stale = saved.toBuilder().setAppliedRevision(ready.getRevision())
                    .setMember(saved.getMember().toBuilder().setLease(ready)).build();
            assertTrue(f.service.receipts.replace(operation, saved, stale));
            assertThrows(IllegalStateException.class, () -> session.resolvePending(Instant.now().plusSeconds(4)));
            assertEquals(ready, session.current().orElseThrow());
            assertFalse(session.admissionOpen());
            assertTrue(session.unresolved());
            assertFalse(session.terminal());
            assertThrows(IllegalStateException.class, () -> session.renew(Instant.now().plusSeconds(4)));

            var confirmed = fenced ? saved.toBuilder().setRejected(WorkerMutationRejected.newBuilder()
                    .setReason(WorkerMutationRejected.Reason.FENCED)).build() : saved;
            assertTrue(f.service.receipts.replace(operation, stale, confirmed));
            if (fenced) {
                assertThrows(IllegalStateException.class, () -> session.resolvePending(Instant.now().plusSeconds(4)));
                assertTrue(session.terminal());
                assertFalse(session.currentLeaseLive());
                assertFalse(session.admissionOpen());
                assertThrows(IllegalStateException.class, () -> session.renew(Instant.now().plusSeconds(4)));
            } else {
                var renewed = session.resolvePending(Instant.now().plusSeconds(4)).orElseThrow();
                assertEquals(saved.getMember().getLease(), renewed);
                assertEquals(renewed, session.admissionReadyLease().orElseThrow());
                assertFalse(session.terminal());
            }
            assertFalse(session.unresolved());
            assertEquals(3, f.service.mutations.get());
            assertEquals(2, f.service.resolutions.get());
        }
    }

    @Test void lostRenewalCannotUndoDrainOrShortenTheOriginalLease() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            session.register(Optional.empty(), Instant.now().plusSeconds(4));
            var ready = session.markReady(Instant.now().plusSeconds(4));
            var drained = session.beginDrain(Instant.now().plusSeconds(4));
            f.service.loseAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.renew(Instant.now().plusSeconds(4))).getStatus().getCode());
            var renewal = f.service.memberLease;
            assertContradictoryLease(f.service, session, drained,
                    renewal.toBuilder().setLifecycle(WorkerLifecycle.WORKER_READY).build());
            var previousExpiry = MetaWireCodec.decodeInstant(drained.getCommittedExpiresAt());
            assertContradictoryLease(f.service, session, drained,
                    renewal.toBuilder().setCommittedExpiresAt(at(previousExpiry.minusMillis(1))).build());
            assertEquals(renewal, session.resolvePending(Instant.now().plusSeconds(4)).orElseThrow());
            assertFalse(session.unresolved());
            assertFalse(session.admissionOpen());
            assertEquals(renewal, session.existingMembership(ready).orElseThrow());
            assertEquals(4, f.service.mutations.get());
            assertEquals(3, f.service.resolutions.get());
        }
    }

    @Test void markingReadyCannotGrantANewLeaseThroughResolution() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            var registered = session.register(Optional.empty(), Instant.now().plusSeconds(4));
            f.service.loseAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.markReady(Instant.now().plusSeconds(4))).getStatus().getCode());
            var expiry = MetaWireCodec.decodeInstant(registered.getCommittedExpiresAt());
            var ready = f.service.memberLease;
            assertContradictoryLease(f.service, session, registered,
                    ready.toBuilder().setCommittedExpiresAt(at(expiry.plusSeconds(1))).build());
            assertEquals(ready, session.resolvePending(Instant.now().plusSeconds(4)).orElseThrow());
            assertEquals(ready, session.admissionReadyLease().orElseThrow());
            assertEquals(2, f.service.mutations.get());
            assertEquals(2, f.service.resolutions.get());
        }
    }

    private static void assertContradictoryLease(FixtureService service, WorkerMembershipSession session,
            WorkerLease previous, WorkerLease contradictory) {
        var original = service.receipts.values().stream()
                .filter(receipt -> receipt.getMember().getLease().equals(service.memberLease))
                .findFirst().orElseThrow();
        var operation = original.getOperationId();
        var changed = original.toBuilder().setMember(original.getMember().toBuilder().setLease(contradictory)).build();
        assertTrue(service.receipts.replace(operation, original, changed));
        assertThrows(IllegalStateException.class, () -> session.resolvePending(Instant.now().plusSeconds(4)));
        assertEquals(previous, session.current().orElseThrow());
        assertTrue(session.unresolved());
        assertFalse(session.terminal());
        assertFalse(session.admissionOpen());
        assertThrows(IllegalStateException.class, () -> session.renew(Instant.now().plusSeconds(4)));
        assertTrue(service.receipts.replace(operation, changed, original));
    }

    @Test void renewalMustKeepTheRegisteredInstantAndPayloadOfTheOriginalProcess() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            session.register(Optional.empty(), Instant.now().plusSeconds(4));
            var ready = session.markReady(Instant.now().plusSeconds(4));
            f.service.loseAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.renew(Instant.now().plusSeconds(4))).getStatus().getCode());
            var saved = f.service.receipts.values().stream()
                    .filter(receipt -> receipt.getMember().getLease().equals(f.service.memberLease))
                    .findFirst().orElseThrow();
            var member = saved.getMember();
            var changedTime = at(MetaWireCodec.decodeInstant(member.getRegisteredAt()).minusMillis(1));
            var changedPayload = WorkerRegistryIntentCodec.sha256(
                    WorkerRegistryIntentCodec.registrationPayload(registration("b", 3)));
            for (var changed : List.of(member.toBuilder().setRegisteredAt(changedTime).build(),
                    member.toBuilder().setRegistrationPayloadSha256(changedPayload).build())) {
                var inconsistent = saved.toBuilder().setMember(changed).build();
                assertTrue(f.service.receipts.replace(saved.getOperationId(), saved, inconsistent));
                assertThrows(IllegalStateException.class, () -> session.resolvePending(Instant.now().plusSeconds(4)));
                assertTrue(session.unresolved());
                assertFalse(session.admissionOpen());
                assertEquals(ready, session.current().orElseThrow());
                assertTrue(f.service.receipts.replace(saved.getOperationId(), inconsistent, saved));
            }
            var original = session.resolvePending(Instant.now().plusSeconds(4)).orElseThrow();
            assertEquals(original, session.admissionReadyLease().orElseThrow());
            assertEquals(3, f.service.mutations.get());
            assertEquals(3, f.service.resolutions.get());
        }
    }

    @Test void cancelledWorkerRegistrationDoesNotRequireResolution() throws Exception {
        try (var f = new Fixture(); var context = Context.current().withCancellation()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            context.cancel(null);
            context.run(() -> assertEquals(Status.Code.CANCELLED, assertThrows(StatusRuntimeException.class,
                    () -> session.register(Optional.empty(), Instant.now().plusSeconds(4))).getStatus().getCode()));
            assertFalse(session.unresolved());
            Thread.currentThread().interrupt();
            try {
                assertEquals(Status.Code.CANCELLED, assertThrows(StatusRuntimeException.class,
                        () -> session.register(Optional.empty(), Instant.now().plusSeconds(4))).getStatus().getCode());
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            assertFalse(session.unresolved());
            assertEquals(0, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
            session.register(Optional.empty(), Instant.now().plusSeconds(4));
            assertEquals(1, f.service.mutations.get());
        }
    }

    @Test void actualWorkerSessionUsesExactLostReceiptAndTerminalSameFence() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            f.service.loseAck = true;
            assertThrows(RuntimeException.class, () -> session.register(java.util.Optional.empty(),
                    Instant.now().plusSeconds(4)));
            assertTrue(session.unresolved());
            assertFalse(session.admissionOpen());
            assertThrows(IllegalStateException.class, () -> session.register(java.util.Optional.empty(),
                    Instant.now().plusSeconds(4)));
            assertEquals(1, f.service.mutations.get());
            var saved = f.service.receipts.values().iterator().next();
            f.service.receipts.clear();
            assertTrue(session.resolvePending(Instant.now().plusSeconds(4)).isEmpty());
            assertTrue(session.unresolved());
            f.service.receipts.put(saved.getOperationId(), saved);
            var registered = session.resolvePending(Instant.now().plusSeconds(4)).orElseThrow();
            assertEquals(WorkerLifecycle.WORKER_REGISTERED, registered.getLifecycle());
            assertFalse(session.admissionOpen());
            f.service.loseAck = false;
            var ready = session.markReady(Instant.now().plusSeconds(4));
            assertEquals(registered.getFence(), ready.getFence());
            assertTrue(session.admissionOpen());
            var renewed = session.renew(Instant.now().plusSeconds(4));
            assertEquals(ready.getRegistrationRecordSha256(), renewed.getRegistrationRecordSha256());
            assertTrue(session.admissionOpen());
            session.beginDrain(Instant.now().plusSeconds(4));
            assertFalse(session.admissionOpen());
            session.unregister(Instant.now().plusSeconds(4));
            assertTrue(session.terminal());
            assertThrows(IllegalStateException.class, () -> session.renew(Instant.now().plusSeconds(4)));
            assertEquals(5, f.service.mutations.get());
        }
    }

    @Test void actualWorkerHostSelectsRootAndRegistersOriginalListenerWithoutHttpAuthority() throws Exception {
        try (var f = new Fixture()) {
            var path = java.nio.file.Files.createDirectory(temporary.resolve("original-worker-process"));
            var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
            var executor = Executors.newSingleThreadScheduledExecutor();
            try {
                var root = new MetaRoute(new byte[]{1}, new byte[]{2},
                        "system/root-directory/v1".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 1, 1, 1);
                var host = new WorkerMetaMembershipDeployment(f.client, root, process, Duration.ofSeconds(30),
                        Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                assertFalse(host.admissionOpen());
                var local = process.identity();
                var actual = new org.pangrova.protocol.rest.worker.WorkerRegistrationRequest("a", "worker.example",
                        8090, 8091, 0, 2, null, java.util.List.of(), "NATIVE",
                        org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.encode(
                                org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory()), 0,
                        new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(local.ownershipDomainId(), local.incarnationId()));
                assertEquals(WorkerLifecycle.WORKER_READY, host.register(actual, java.util.Optional.empty()).getLifecycle());
                assertTrue(host.admissionOpen());
                assertEquals(1, f.root.reads.get());
                assertThrows(RuntimeException.class, () -> f.client.resolveScopeRoute(root,
                        ByteString.copyFromUtf8("system/execution-owner/v1"), Instant.now().plusSeconds(4)));
                assertEquals(2, f.root.reads.get());
                assertEquals(1, f.service.registrationMutations.get());
                assertEquals(local.incarnationId(), f.service.memberRegistration.getIdentity().getIncarnationId());
                assertEquals(8091, f.service.memberRegistration.getTransportPort());
                host.beginDrain();
                assertFalse(host.admissionOpen());
                host.unregisterAfterDrain();
                host.close();
                process.closeAfterDrain(() -> {});
                var reopened = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
                try {
                    var next = new WorkerMetaMembershipDeployment(f.client, root, reopened, Duration.ofSeconds(30),
                            Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                    var current = reopened.identity();
                    var reg = f.service.memberRegistration.toBuilder().setIdentity(WorkerProcessIdentity.newBuilder()
                            .setWorkerId("a").setAdmissionDomainId(current.ownershipDomainId()).setIncarnationId(current.incarnationId())).build();
                    assertThrows(IllegalArgumentException.class, () -> next.registerSelected(reg, java.util.Optional.empty()));
                    assertFalse(next.admissionOpen());
                    assertTrue(reopened.isRetired(local));
                    assertEquals(1, f.service.registrationMutations.get());
                } finally {
                    reopened.closeAfterDrain(() -> {});
                }
            } finally {
                executor.shutdownNow();
                process.closeAfterDrain(() -> {});
            }
        }
    }

    private static MetaRoute rootRoute() {
        return new MetaRoute(new byte[]{1}, new byte[]{2},
                "system/root-directory/v1".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 1, 1, 1);
    }

    private static org.pangrova.protocol.rest.worker.WorkerRegistrationRequest workerRequest(
            String workerId, org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity local) {
        return new org.pangrova.protocol.rest.worker.WorkerRegistrationRequest(workerId, "worker.example",
                8090, 8091, 0, 2, null, java.util.List.of(), "NATIVE",
                org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.encode(
                        org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory()), 0,
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        local.ownershipDomainId(), local.incarnationId()));
    }

    private static void retireOriginalWorker(WorkerMetaMembershipDeployment host) {
        host.beginDrain();
        host.unregisterAfterDrain();
        host.close();
    }

    @Test void restartedWorkerUsesExactMetaCurrentFenceForReplacement() throws Exception {
        try (var f = new Fixture()) {
            var path = java.nio.file.Files.createDirectory(temporary.resolve("restarted-replacement"));
            var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
            var executor = Executors.newSingleThreadScheduledExecutor();
            try {
                var root = rootRoute();
                var host = new WorkerMetaMembershipDeployment(f.client, root, process, Duration.ofSeconds(30),
                        Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                var local = process.identity();
                assertEquals(WorkerLifecycle.WORKER_READY,
                        host.register(workerRequest("a", local), java.util.Optional.empty()).getLifecycle());
                assertEquals(0, f.service.points.get());
                retireOriginalWorker(host);
                process.closeAfterDrain(() -> {});
                var reopened = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
                try {
                    var next = new WorkerMetaMembershipDeployment(f.client, root, reopened, Duration.ofSeconds(30),
                            Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                    f.service.allowReplace = true;
                    var current = reopened.identity();
                    var ready = next.register(workerRequest("a", current), java.util.Optional.empty());
                    assertEquals(WorkerLifecycle.WORKER_READY, ready.getLifecycle());
                    assertEquals(1, f.service.points.get());
                    assertFalse(f.service.lastPoint.hasExpected());
                    assertEquals("a", f.service.lastPoint.getWorkerId());
                    assertEquals(local.incarnationId(), f.service.replacedPredecessor.getIdentity().getIncarnationId());
                    assertEquals(1, f.service.replacedPredecessor.getGeneration());
                    assertEquals(1, f.service.replacedPredecessor.getFencingToken());
                    assertEquals(current.incarnationId(), ready.getFence().getIdentity().getIncarnationId());
                    assertEquals(2, ready.getFence().getGeneration());
                    assertEquals(2, ready.getFence().getFencingToken());
                    assertEquals(2, f.service.registrationMutations.get());
                    assertTrue(reopened.isRetired(local));
                    assertTrue(next.admissionOpen());
                    retireOriginalWorker(next);
                } finally {
                    reopened.closeAfterDrain(() -> {});
                }
            } finally {
                executor.shutdownNow();
                process.closeAfterDrain(() -> {});
            }
        }
    }

    @Test void restartPredecessorKnownAbsentAllowsInitialMetaRegistration() throws Exception {
        try (var f = new Fixture()) {
            var path = java.nio.file.Files.createDirectory(temporary.resolve("restarted-absent"));
            var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
            var executor = Executors.newSingleThreadScheduledExecutor();
            try {
                var root = rootRoute();
                var host = new WorkerMetaMembershipDeployment(f.client, root, process, Duration.ofSeconds(30),
                        Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                var local = process.identity();
                host.register(workerRequest("a", local), java.util.Optional.empty());
                retireOriginalWorker(host);
                process.closeAfterDrain(() -> {});
                f.service.memberRegistration = null;
                f.service.memberLease = null;
                var reopened = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
                try {
                    var next = new WorkerMetaMembershipDeployment(f.client, root, reopened, Duration.ofSeconds(30),
                            Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                    var current = reopened.identity();
                    var ready = next.register(workerRequest("a", current), java.util.Optional.empty());
                    assertEquals(WorkerLifecycle.WORKER_READY, ready.getLifecycle());
                    assertEquals(1, f.service.points.get());
                    assertFalse(f.service.lastPoint.hasExpected());
                    assertEquals(current.incarnationId(), ready.getFence().getIdentity().getIncarnationId());
                    assertEquals(1, ready.getFence().getGeneration());
                    assertEquals(1, ready.getFence().getFencingToken());
                    assertEquals(2, f.service.registrationMutations.get());
                    assertTrue(reopened.isRetired(local));
                    retireOriginalWorker(next);
                } finally {
                    reopened.closeAfterDrain(() -> {});
                }
            } finally {
                executor.shutdownNow();
                process.closeAfterDrain(() -> {});
            }
        }
    }

    @Test void restartPredecessorUnavailableFailsClosed() throws Exception {
        try (var f = new Fixture()) {
            var path = java.nio.file.Files.createDirectory(temporary.resolve("restarted-unavailable"));
            var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
            var executor = Executors.newSingleThreadScheduledExecutor();
            try {
                var root = rootRoute();
                var host = new WorkerMetaMembershipDeployment(f.client, root, process, Duration.ofSeconds(30),
                        Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                host.register(workerRequest("a", process.identity()), java.util.Optional.empty());
                retireOriginalWorker(host);
                process.closeAfterDrain(() -> {});
                var reopened = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
                try {
                    var next = new WorkerMetaMembershipDeployment(f.client, root, reopened, Duration.ofSeconds(30),
                            Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                    int reads = 0;
                    for (var reason : java.util.List.of(WorkerUnavailable.Reason.PERMISSION_DENIED,
                            WorkerUnavailable.Reason.UNAVAILABLE, WorkerUnavailable.Reason.STALE_ROUTE,
                            WorkerUnavailable.Reason.DEADLINE_EXCEEDED, WorkerUnavailable.Reason.CAPACITY)) {
                        f.service.pointUnavailable = reason;
                        var failure = assertThrows(IllegalStateException.class,
                                () -> next.register(workerRequest("a", reopened.identity()),
                                        java.util.Optional.empty()));
                        assertTrue(failure.getMessage().contains(reason.name()));
                        reads++;
                        assertEquals(reads, f.service.points.get());
                        assertEquals(1, f.service.registrationMutations.get());
                        assertFalse(next.admissionOpen());
                    }
                } finally {
                    reopened.closeAfterDrain(() -> {});
                }
            } finally {
                executor.shutdownNow();
                process.closeAfterDrain(() -> {});
            }
        }
    }

    @Test void restartPredecessorMalformedMemberFailsClosed() throws Exception {
        try (var f = new Fixture()) {
            var path = java.nio.file.Files.createDirectory(temporary.resolve("restarted-malformed"));
            var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
            var executor = Executors.newSingleThreadScheduledExecutor();
            try {
                var root = rootRoute();
                var host = new WorkerMetaMembershipDeployment(f.client, root, process, Duration.ofSeconds(30),
                        Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                host.register(workerRequest("a", process.identity()), java.util.Optional.empty());
                retireOriginalWorker(host);
                process.closeAfterDrain(() -> {});
                f.service.memberLease = f.service.memberLease.toBuilder()
                        .setRegistrationRecordSha256(ByteString.copyFrom(new byte[32])).build();
                var reopened = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
                try {
                    var next = new WorkerMetaMembershipDeployment(f.client, root, reopened, Duration.ofSeconds(30),
                            Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                    assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                            () -> next.register(workerRequest("a", reopened.identity()),
                                    java.util.Optional.empty())).getStatus().getCode());
                    assertEquals(1, f.service.points.get());
                    assertEquals(1, f.service.registrationMutations.get());
                    assertFalse(next.admissionOpen());
                } finally {
                    reopened.closeAfterDrain(() -> {});
                }
            } finally {
                executor.shutdownNow();
                process.closeAfterDrain(() -> {});
            }
        }
    }

    @Test void restartPredecessorForeignMetaMemberFailsClosed() throws Exception {
        try (var f = new Fixture()) {
            var path = java.nio.file.Files.createDirectory(temporary.resolve("restarted-foreign"));
            var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
            var executor = Executors.newSingleThreadScheduledExecutor();
            try {
                var root = rootRoute();
                var host = new WorkerMetaMembershipDeployment(f.client, root, process, Duration.ofSeconds(30),
                        Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                var local = process.identity();
                host.register(workerRequest("a", local), java.util.Optional.empty());
                retireOriginalWorker(host);
                process.closeAfterDrain(() -> {});
                var foreign = registration("a", 2).toBuilder().setIdentity(WorkerProcessIdentity.newBuilder()
                        .setWorkerId("a").setAdmissionDomainId(local.ownershipDomainId())
                        .setIncarnationId(java.util.UUID.randomUUID().toString())).build();
                f.service.memberRegistration = foreign;
                f.service.memberLease = lease(foreign, f.service.registered, 1, 1, WorkerLifecycle.WORKER_READY);
                var reopened = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
                try {
                    var next = new WorkerMetaMembershipDeployment(f.client, root, reopened, Duration.ofSeconds(30),
                            Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                    assertThrows(IllegalArgumentException.class,
                            () -> next.register(workerRequest("a", reopened.identity()),
                                    java.util.Optional.empty()));
                    assertEquals(1, f.service.points.get());
                    assertEquals(1, f.service.registrationMutations.get());
                    assertFalse(next.admissionOpen());
                } finally {
                    reopened.closeAfterDrain(() -> {});
                }
            } finally {
                executor.shutdownNow();
                process.closeAfterDrain(() -> {});
            }
        }
    }

    private static TaskAdmissionSealRequest taskSeal(WorkerLease ready) {
        var local = ready.getFence().getIdentity();
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("execution").setTaskId("task")
                .setControlEpoch(1).setPlanEpoch(1).setFencingToken(1).setAttemptId(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("original").setFencingToken(1))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(local.getAdmissionDomainId())
                        .setIncarnationId(local.getIncarnationId()));
        return TaskAdmissionSealRequest.newBuilder().setAttempt(attempt).setDeadlineEpochMs(Instant.now().plusSeconds(20).toEpochMilli())
                .setCanonicalRequestChecksum(Checksum.newBuilder().setAlgorithmValue(1).setDigest(ByteString.copyFromUtf8("12345678901234567890123456789012"))).build();
    }

    @Test void originalSelectionJoinsOnlyTheOverlappingRenewalWithinItsDeadline() throws Exception {
        overlapSelectionAndRenewal(false);
    }

    @Test void anUnknownOverlappingRenewalNeverAuthorizesTheReturnedTaskProof() throws Exception {
        overlapSelectionAndRenewal(true);
    }

    private void overlapSelectionAndRenewal(boolean loseRenewal) throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            var scheduler = Executors.newSingleThreadScheduledExecutor();
            var requests = Executors.newSingleThreadExecutor();
            var host = new WorkerHardMembership(session, Duration.ofSeconds(30), Duration.ofSeconds(3),
                    Duration.ofMillis(100), scheduler);
            try {
                var ready = host.registerReady(java.util.Optional.empty());
                var root = new MetaRoute(new byte[]{1}, new byte[]{2},
                        "system/root-directory/v1".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 1, 1, 1);
                var client = f.client.workerExecutionAuthority(root, ROUTE);
                var seal = taskSeal(ready);
                f.taskProof.ready = ready;
                f.service.blockRenew = true;
                var replying = new CountDownLatch(1);
                f.taskProof.beforeReply = () -> {
                    host.startRenewal(() -> {});
                    try {
                        if (!f.service.renewEntered.await(2, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Renewal did not overlap the task observation");
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                    replying.countDown();
                };
                var result = requests.submit(() -> host.readSelection(client, seal, ByteString.EMPTY));
                assertTrue(replying.await(3, TimeUnit.SECONDS));
                assertThrows(java.util.concurrent.TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
                assertFalse(host.admissionOpen());
                var expired = seal.toBuilder().setDeadlineEpochMs(Instant.now().plusMillis(35).toEpochMilli()).build();
                var timeout = assertThrows(io.grpc.StatusRuntimeException.class,
                        () -> host.readSelection(client, expired, ByteString.EMPTY));
                assertEquals(Status.Code.DEADLINE_EXCEEDED, timeout.getStatus().getCode());
                scheduler.shutdown();
                f.service.blockRenew = false;
                f.service.loseAck = loseRenewal;
                f.service.releaseRenew.countDown();
                if (loseRenewal) {
                    var failure = assertThrows(java.util.concurrent.ExecutionException.class,
                            () -> result.get(2, TimeUnit.SECONDS));
                    assertTrue(failure.getCause() instanceof IllegalStateException);
                    assertTrue(session.unresolved());
                    assertFalse(host.admissionOpen());
                    assertThrows(IllegalStateException.class, () -> host.readSelection(client, seal, ByteString.EMPTY));
                    assertEquals(0, f.service.resolutions.get());
                    f.service.loseAck = false;
                } else {
                    assertEquals(1, result.get(2, TimeUnit.SECONDS).originalControlEpoch());
                }
                assertEquals(1, f.taskProof.reads.get());
                host.beginDrain();
                assertThrows(IllegalStateException.class, () -> host.readSelection(client, seal, ByteString.EMPTY));
                assertEquals(1, f.taskProof.reads.get());
                host.unregisterAfterDrain();
                host.close();
            } finally {
                f.service.releaseRenew.countDown();
                requests.shutdownNow();
                scheduler.shutdownNow();
            }
        }
    }

    @Test void originalSelectedWorkerTaskUsesCurrentReadyAndStrictPrivateProof() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            var executor = Executors.newSingleThreadScheduledExecutor();
            var host = new WorkerHardMembership(session, Duration.ofSeconds(30), Duration.ofSeconds(3),
                    Duration.ofSeconds(2), executor);
            try {
                var ready = host.registerReady(java.util.Optional.empty());
                var root = new MetaRoute(new byte[]{1}, new byte[]{2},
                        "system/root-directory/v1".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 1, 1, 1);
                var client = f.client.workerExecutionAuthority(root, ROUTE);
                var seal = taskSeal(ready);
                f.taskProof.ready = host.currentReadyLease();
                assertEquals(1, client.read(seal, f.taskProof.ready, Duration.ofSeconds(3)).originalControlEpoch());
                var renewed = session.renew(Instant.now().plusSeconds(3));
                assertEquals(renewed, host.currentReadyLease());
                f.taskProof.ready = renewed;
                client.read(seal, renewed, Duration.ofSeconds(3)).requireFresh();
                for (int malformed = 1; malformed <= 5; malformed++) {
                    f.taskProof.malformed = malformed;
                    assertThrows(RuntimeException.class, () -> client.read(seal, renewed, Duration.ofSeconds(3)));
                }
                assertThrows(RuntimeException.class, () -> client.read(seal,
                        renewed.toBuilder().setLifecycle(WorkerLifecycle.WORKER_REGISTERED).build(), Duration.ofSeconds(3)));
                assertEquals(7, f.taskProof.reads.get());
                var expected = java.util.Map.of(10, io.grpc.Status.Code.DATA_LOSS, 11, io.grpc.Status.Code.UNAVAILABLE,
                        12, io.grpc.Status.Code.UNAVAILABLE, 13, io.grpc.Status.Code.UNAVAILABLE,
                        14, io.grpc.Status.Code.PERMISSION_DENIED, 15, io.grpc.Status.Code.DEADLINE_EXCEEDED,
                        16, io.grpc.Status.Code.DATA_LOSS, 40, io.grpc.Status.Code.DATA_LOSS);
                for (var entry : expected.entrySet()) {
                    f.taskProof.malformed = entry.getKey();
                    var failure = assertThrows(io.grpc.StatusRuntimeException.class,
                            () -> client.read(seal, renewed, Duration.ofSeconds(3)));
                    assertEquals(entry.getValue(), failure.getStatus().getCode());
                }
                assertEquals(15, f.taskProof.reads.get());
                var quality = ByteString.copyFrom(new byte[]{(byte) 0xff, 'Q', 'U', 'A', 1});
                f.taskProof.malformed = 0;
                client.read(seal, renewed, Duration.ofSeconds(3), quality).requireFresh();
                for (int malformed = 6; malformed <= 9; malformed++) {
                    f.taskProof.malformed = malformed;
                    assertThrows(RuntimeException.class, () -> client.read(seal, renewed, Duration.ofSeconds(3), quality));
                }
                assertEquals(20, f.taskProof.reads.get());
                host.beginDrain();
                assertThrows(IllegalStateException.class, host::currentReadyLease);
                host.unregisterAfterDrain();
                host.close();
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test void existingMembershipOnlySurvivesDrainForTheExactOriginalProcess() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            var executor = Executors.newSingleThreadScheduledExecutor();
            var host = new WorkerHardMembership(session, Duration.ofSeconds(30), Duration.ofSeconds(3),
                    Duration.ofSeconds(2), executor);
            try {
                var ready = host.registerReady(java.util.Optional.empty());
                assertEquals(ready, host.requireSameMembership(ready));
                host.beginDrain();
                assertFalse(host.admissionOpen());
                assertThrows(IllegalStateException.class, host::currentReadyLease);
                var existing = host.requireSameMembership(ready);
                assertEquals(WorkerLifecycle.WORKER_DRAINING, existing.getLifecycle());
                assertThrows(IllegalStateException.class, () -> host.requireSameMembership(existing));
                assertThrows(IllegalStateException.class, () -> host.requireSameMembership(ready.toBuilder()
                        .setRegistrationRevision(ready.getRegistrationRevision() + 1).build()));
                assertThrows(IllegalStateException.class, () -> host.requireSameMembership(ready.toBuilder()
                        .setFence(ready.getFence().toBuilder().setGeneration(ready.getFence().getGeneration() + 1))
                        .build()));
                assertThrows(IllegalStateException.class, () -> host.requireSameMembership(ready.toBuilder()
                        .setRegistrationRecordSha256(ByteString.copyFrom(new byte[32])).build()));
                host.unregisterAfterDrain();
                assertThrows(IllegalStateException.class, () -> host.requireSameMembership(ready));
                host.close();
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test void delayedLostKnownWorkerLeaseNeverReanchorsAdmission() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofMillis(100));
            f.service.loseAck = true;
            assertThrows(RuntimeException.class, () -> session.register(java.util.Optional.empty(), Instant.now().plusSeconds(4)));
            assertFalse(new CountDownLatch(1).await(150, TimeUnit.MILLISECONDS));
            assertEquals(WorkerLifecycle.WORKER_REGISTERED,
                    session.resolvePending(Instant.now().plusSeconds(4)).orElseThrow().getLifecycle());
            assertFalse(session.currentLeaseLive());
            assertFalse(session.admissionOpen());
            assertThrows(RuntimeException.class, () -> session.markReady(Instant.now().plusSeconds(4)));
            assertEquals(1, f.service.registrationMutations.get());
        }
    }

    @Test void originalHardWorkerHostResolvesLostRegistrationAndFencesWhileRenewing() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            var executor = Executors.newSingleThreadScheduledExecutor();
            var host = new WorkerHardMembership(session, Duration.ofSeconds(30), Duration.ofSeconds(3),
                    Duration.ofMillis(100), executor);
            try {
                assertFalse(host.admissionOpen());
                f.service.loseAck = true;
                assertEquals(WorkerLifecycle.WORKER_READY, host.registerReady(java.util.Optional.empty()).getLifecycle());
                assertEquals(2, f.service.mutations.get());
                assertTrue(host.admissionOpen());
                f.service.loseAck = false;
                f.service.blockRenew = true;
                host.startRenewal(() -> {});
                assertTrue(f.service.renewEntered.await(2, TimeUnit.SECONDS));
                assertFalse(host.admissionOpen());
                var sampling = Executors.newSingleThreadExecutor();
                try {
                    var entered = new CountDownLatch(1);
                    var sample = sampling.submit(() -> {
                        entered.countDown();
                        return host.sampleLease();
                    });
                    assertTrue(entered.await(1, TimeUnit.SECONDS));
                    assertThrows(java.util.concurrent.TimeoutException.class,
                            () -> sample.get(100, TimeUnit.MILLISECONDS));
                    assertFalse(host.admissionOpen());
                    f.service.releaseRenew.countDown();
                    f.service.blockRenew = false;
                    var renewed = sample.get(2, TimeUnit.SECONDS).orElseThrow();
                    assertEquals(WorkerLifecycle.WORKER_READY, renewed.getLifecycle());
                    assertTrue(renewed.getRevision() > 2);
                } finally {
                    sampling.shutdownNow();
                    assertTrue(sampling.awaitTermination(5, TimeUnit.SECONDS));
                }
                host.beginDrain();
                assertFalse(host.admissionOpen());
                assertTrue(host.sampleLease().isEmpty());
                host.unregisterAfterDrain();
                assertTrue(session.terminal());
                assertEquals(1, f.service.registrationMutations.get());
                assertThrows(IllegalStateException.class, host::requireLive);
                host.close();
            } finally {
                f.service.releaseRenew.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test void taskGateNeverWaitsOnActualInFlightHardMembershipRpc() throws Exception {
        try (var f = new Fixture()) {
            var session = f.client.workerMembership(ROUTE, registration("a", 2), Duration.ofSeconds(30));
            session.register(java.util.Optional.empty(), Instant.now().plusSeconds(4));
            session.markReady(Instant.now().plusSeconds(4));
            assertTrue(session.admissionOpen());
            f.service.blockRenew = true;
            var executor = Executors.newFixedThreadPool(2);
            try {
                var renewing = executor.submit(() -> session.renew(Instant.now().plusSeconds(4)));
                assertTrue(f.service.renewEntered.await(2, TimeUnit.SECONDS));
                var admitted = executor.submit(session::admissionOpen);
                assertFalse(admitted.get(300, TimeUnit.MILLISECONDS));
                f.service.releaseRenew.countDown();
                assertNotNull(renewing.get(2, TimeUnit.SECONDS));
                assertTrue(session.admissionOpen());
            } finally {
                f.service.releaseRenew.countDown();
                executor.shutdownNow();
            }
        }
    }

    @Test void telemetryPeerProofBindsExactOriginalLeafIdentityRootCutAndLiveReadyLease() throws Exception {
        try (var f = new Fixture()) {
            var request = VerifyWorkerTelemetryPeerRequest.newBuilder().setRoute(WIRE_ROUTE)
                    .setOriginalLeafSha256(ByteString.copyFrom(new byte[]{
                            1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}))
                    .setExpected(identity("a", 2)).setAbsoluteDeadline(expires()).build();
            var verified = (WorkerTelemetryVerification.Verified) f.client.verifyWorkerTelemetryPeer(ROUTE, request);
            assertEquals(request.getOriginalLeafSha256(), verified.claim().getOriginalLeafSha256());
            assertThrows(IllegalStateException.class, verified::claim);
            for (int mode : new int[]{1, 2, 3, 4, 6}) {
                f.service.telemetryMode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> f.client.verifyWorkerTelemetryPeer(ROUTE, request)).getStatus().getCode());
            }
            f.service.telemetryMode = 5;
            assertTrue(f.client.verifyWorkerTelemetryPeer(ROUTE, request)
                    instanceof WorkerTelemetryVerification.Unavailable);
        }
    }

    private static ReportWorkerSoftTelemetryRequest directSample(long sequence) {
        return ReportWorkerSoftTelemetryRequest.newBuilder().setRoute(WIRE_ROUTE)
                .setAbsoluteDeadline(expires()).setExpected(fence(registration("a", 2)))
                .setSample(WorkerSoftTelemetry.newBuilder().setMemoryPressure(
                        org.pangrova.protocol.meta.v1.WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_LOW)
                        .setAvailableMemoryBytes(128).setCpuUtilization(0.25).setInFlightTaskCount(2)
                        .setSampleSequence(sequence)).build();
    }

    @Test void discoveryUsesCurrentReadyMemberAndRejectsAnOlderSubsequentList() throws Exception {
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(3))) {
            var leaf = WorkerRegistryIntentCodec.sha256(ByteString.copyFromUtf8("same original leaf"));
            var sample = directSample(1);
            assertFalse(discovery.recordWorkerTelemetry(leaf, sample, Instant.now().plusSeconds(3)));
            discovery.resync(Instant.now().plusSeconds(3));
            assertTrue(discovery.recordWorkerTelemetry(leaf, sample, Instant.now().plusSeconds(3)));
            assertEquals(128, discovery.currentWorkerTelemetry("a").orElseThrow().availableMemoryBytes());
            assertFalse(discovery.recordWorkerTelemetry(leaf, sample, Instant.now().plusSeconds(3)));
            assertTrue(discovery.currentWorkerTelemetry("b").isEmpty());
            f.service.changedStatic = true;
            discovery.follow(Instant.now().plusSeconds(3));
            assertTrue(discovery.currentWorkerTelemetry("a").isEmpty());

            // The fixture's original List remains at index 10 after Watch has applied index 12.
            // An older cut must not resurrect the selected worker or its advisory sample.
            assertThrows(IllegalArgumentException.class, () -> discovery.resync(Instant.now().plusSeconds(3)));
            assertTrue(discovery.currentWorkerTelemetry("a").isEmpty());
        }
    }

    @Test void completedTelemetryCannotRepublishAfterDiscoveryCloses() throws Exception {
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(3))) {
            var leaf = WorkerRegistryIntentCodec.sha256(ByteString.copyFromUtf8("same original leaf"));
            var sample = directSample(1);
            discovery.resync(Instant.now().plusSeconds(3));
            var executor = Executors.newSingleThreadExecutor();
            try {
                f.service.pauseTelemetry = true;
                var pending = executor.submit(() -> discovery.recordWorkerTelemetry(
                        leaf, sample, Instant.now().plusSeconds(3)));
                assertTrue(f.service.telemetryEntered.await(3, TimeUnit.SECONDS));
                discovery.close();
                f.service.releaseTelemetry.countDown();
                assertThrows(java.util.concurrent.ExecutionException.class, () -> pending.get(4, TimeUnit.SECONDS));
                assertTrue(discovery.currentWorkerTelemetry("a").isEmpty());
            } finally {
                f.service.releaseTelemetry.countDown();
                executor.shutdownNow();
            }
        }
    }

    @Test void delayedAuthenticatedSampleCannotCrossIdenticalRosterResync() throws Exception {
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(4))) {
            var leaf = WorkerRegistryIntentCodec.sha256(ByteString.copyFromUtf8("same original leaf"));
            var sample = directSample(1);
            discovery.resync(Instant.now().plusSeconds(4));
            var executor = Executors.newSingleThreadExecutor();
            try {
                f.service.pauseTelemetry = true;
                var pending = executor.submit(() -> discovery.recordWorkerTelemetry(
                        leaf, sample, Instant.now().plusSeconds(4)));
                assertTrue(f.service.telemetryEntered.await(3, TimeUnit.SECONDS));
                discovery.resync(Instant.now().plusSeconds(3));
                f.service.releaseTelemetry.countDown();
                assertFalse(pending.get(4, TimeUnit.SECONDS));
                assertTrue(discovery.currentWorkerTelemetry("a").isEmpty());
            } finally {
                f.service.releaseTelemetry.countDown();
                executor.shutdownNow();
            }
        }
    }

    @Test void advisorySoftSamplesRespectBytesOrderAndResyncBarrier() throws Exception {
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(4))) {
            var view = discovery.resync(Instant.now().plusSeconds(4));
            var member = view.members().get("a");
            var identity = identity("a", 2);
            var process = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                    identity.getAdmissionDomainId(), identity.getIncarnationId());
            var current = new org.pangrova.protocol.rest.worker.HeartbeatRequest("a", "LOW", 0.25, 2, 128, process);
            var old = new org.pangrova.protocol.rest.worker.HeartbeatRequest("a", "HIGH", 0.90, 3, 0, process);
            var oversized = new org.pangrova.protocol.rest.worker.HeartbeatRequest("a", "LOW", 0.25, 2, 128,
                    java.util.Collections.nCopies(64, "x".repeat(1024)), java.util.List.of(), process);
            assertThrows(IllegalArgumentException.class, () -> RegistrySoftTelemetry.weight(oversized));
            var state = new RegistrySoftTelemetry(4);
            var budget = MetaCallDeadline.start(Instant.now().plusSeconds(4), Duration.ofSeconds(4));
            long earlier = state.generation();
            long later = state.generation();
            var observed = Instant.now();
            var shortNanos = new java.util.concurrent.atomic.AtomicLong();
            var shorter = MetaCallDeadline.fromOriginalSample(observed.plusSeconds(2), Duration.ofNanos(100),
                    observed, 0, observed, () -> observed, shortNanos::get);
            assertTrue(state.publish(current, later, 2, RegistrySoftTelemetry.weight(current),
                    view.cut(), member.lease(), view, shorter));
            assertFalse(state.publish(old, earlier, 1, RegistrySoftTelemetry.weight(old),
                    view.cut(), member.lease(), view, budget));
            assertEquals(current, state.current("a", view).orElseThrow());
            // The later sample disappears while an older RPC still has an unexpired original budget.
            shortNanos.set(100);
            assertTrue(state.current("a", view).isEmpty());
            budget.requireLive();
            assertFalse(state.publish(old, earlier, 1, RegistrySoftTelemetry.weight(old),
                    view.cut(), member.lease(), view, budget));
            assertFalse(state.pulled("a", member.lease(), 1));
            assertFalse(state.pulled("a", member.lease(), 2));
            assertTrue(state.supersedesPull("a", member.lease()));
            assertTrue(state.publish(current, earlier, 3, RegistrySoftTelemetry.weight(current),
                    view.cut(), member.lease(), view, budget));
            assertTrue(state.pulled("a", member.lease(), 4));
            assertFalse(state.supersedesPull("a", member.lease()));
            assertTrue(state.current("a", view).isEmpty());
            var lease = member.lease();
            assertTrue(state.publishPull(current, state.generation(), 4, view.cut(), lease, view, budget));
            assertEquals(Optional.of(current), state.current("a", view));
            assertFalse(state.publishPull(old, state.generation(), 4, view.cut(), lease, view, shorter));
            assertEquals(Optional.of(current), state.current("a", view));
            var renewed = new WorkerRegistryWatchProjection.Lease(lease.fence(), lease.revision() + 1,
                    lease.staticRevision(), lease.staticSha256(), lease.lifecycle(), lease.expiresAt().plusSeconds(1));
            var next = new WorkerRegistryWatchProjection.Member(member.registration(), renewed, false);
            assertTrue(state.current("a", new WorkerRegistryWatchProjection.Snapshot(
                    view.cut(), view.cursor(), Map.of("a", next))).isEmpty());
            assertTrue(state.current("a", view).isEmpty());
            assertTrue(state.publishPull(current, state.generation(), 4, view.cut(), lease, view, budget));
            var fenced = new WorkerRegistryWatchProjection.Member(member.registration(), lease, true);
            assertTrue(state.current("a", new WorkerRegistryWatchProjection.Snapshot(
                    view.cut(), view.cursor(), Map.of("a", fenced))).isEmpty());
            assertTrue(state.current("a", view).isEmpty());
            assertTrue(state.publishPull(current, state.generation(), 4, view.cut(), lease, view, budget));
            state.retain(view);
            assertEquals(Optional.of(current), state.current("a", view));
            state.retain(new WorkerRegistryWatchProjection.Snapshot(view.cut(), view.cursor(), Map.of()));
            state.retain(view);
            assertTrue(state.current("a", view).isEmpty());
            assertTrue(state.publishPull(current, state.generation(), 4, view.cut(), lease, view, budget));
            state.retain(new WorkerRegistryWatchProjection.Snapshot(view.cut(), view.cursor(), Map.of("a", fenced)));
            state.retain(view);
            assertTrue(state.current("a", view).isEmpty());
            long beforeResync = state.generation();
            state.clear();
            assertFalse(state.publish(old, beforeResync, 5, RegistrySoftTelemetry.weight(old),
                    view.cut(), member.lease(), view, budget));
            assertTrue(state.current("a", view).isEmpty());
        }
    }

    @Test void heldTelemetryObservationExpiresOnTheOriginalClockBeforeOneUse() throws Exception {
        try (var f = new Fixture()) {
            var request = VerifyWorkerTelemetryPeerRequest.newBuilder().setRoute(WIRE_ROUTE)
                    .setOriginalLeafSha256(WorkerRegistryIntentCodec.sha256(ByteString.copyFromUtf8("worker leaf")))
                    .setExpected(identity("a", 2)).setAbsoluteDeadline(expires()).build();
            var original = ((WorkerTelemetryVerification.Verified)
                    f.client.verifyWorkerTelemetryPeer(ROUTE, request)).claim();
            var wall = new java.util.concurrent.atomic.AtomicReference<>(Instant.now());
            var nano = new java.util.concurrent.atomic.AtomicLong();
            for (boolean clockRollback : new boolean[] {true, false}) {
                var now = wall.get();
                var deadline = MetaCallDeadline.fromOriginalSample(now.plusSeconds(5), Duration.ofSeconds(2),
                        now, nano.get(), now, wall::get, nano::get);
                var held = new WorkerTelemetryVerification.Verified(original, deadline);
                if (clockRollback) {
                    wall.set(now.minusMillis(1));
                } else {
                    nano.addAndGet(Duration.ofSeconds(2).toNanos());
                }
                assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                        held::claim).getStatus().getCode());
                assertThrows(IllegalStateException.class, held::claim);
            }
        }
    }

    private static org.pangrova.protocol.meta.v1.CoordinatorProcessFence privateCoordinator() {
        return org.pangrova.protocol.meta.v1.CoordinatorProcessFence.newBuilder()
                .setIdentity(org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity.newBuilder()
                        .setCoordinatorId("coordinator").setIncarnation("one"))
                .setGeneration(1).setToken(1).build();
    }

    @Test void actualPrivatePeerBindsOriginalLeafCurrentProcessCoordinatorPurposeAndOneUse() throws Exception {
        try (var f = new Fixture()) {
            ByteString leaf = WorkerRegistryIntentCodec.sha256(ByteString.copyFromUtf8("original TLS fixture leaf"));
            var base = org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest.newBuilder()
                    .setRoute(WIRE_ROUTE).setOriginalLeafSha256(leaf).setPurposeValue(1).setAbsoluteDeadline(expires());
            var current = (WorkerPrivatePeerVerification.Verified) f.client.verifyWorkerPrivatePeer(
                    ROUTE, privateCoordinator(), base.build());
            assertEquals(identity("a", 2), current.claim().getLease().getFence().getIdentity());
            assertThrows(IllegalStateException.class, current::claim);
            base.setExpected(identity("a", 2));
            var exact = (WorkerPrivatePeerVerification.Verified) f.client.verifyWorkerPrivatePeer(
                    ROUTE, privateCoordinator(), base.clone().setAbsoluteDeadline(expires()).build());
            assertEquals(privateCoordinator(), exact.claim().getCoordinator());
            for (int mode : new int[]{1, 2, 3, 4, 6, 7, 8, 9, 10}) {
                f.service.privateMode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> f.client.verifyWorkerPrivatePeer(ROUTE, privateCoordinator(),
                                base.clone().setAbsoluteDeadline(expires()).build())).getStatus().getCode());
            }
            f.service.privateMode = 5;
            assertTrue(f.client.verifyWorkerPrivatePeer(ROUTE, privateCoordinator(),
                    base.clone().setAbsoluteDeadline(expires()).build()) instanceof WorkerPrivatePeerVerification.Unavailable);
            int calls = f.service.privateReads.get();
            assertThrows(IllegalArgumentException.class, () -> f.client.verifyWorkerPrivatePeer(ROUTE,
                    privateCoordinator(), base.clone().setPurposeValue(0).setAbsoluteDeadline(expires()).build()));
            assertEquals(calls, f.service.privateReads.get());
        }
    }

    @Test void heldPrivateProofCannotExtendOriginalMonotonicDeadlineAfterWallRollback() throws Exception {
        try (var f = new Fixture()) {
            var leaf = WorkerRegistryIntentCodec.sha256(ByteString.copyFromUtf8("original leaf"));
            var request = org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest.newBuilder()
                    .setRoute(WIRE_ROUTE).setOriginalLeafSha256(leaf).setPurposeValue(1)
                    .setAbsoluteDeadline(expires()).build();
            var observation = ((WorkerPrivatePeerVerification.Verified)
                    f.client.verifyWorkerPrivatePeer(ROUTE, privateCoordinator(), request)).claim();
            var wall = new java.util.concurrent.atomic.AtomicReference<>(Instant.now());
            var mono = new java.util.concurrent.atomic.AtomicLong();
            var constructor = MetaCallDeadline.class.getDeclaredConstructor(Instant.class, Duration.class,
                    java.util.function.Supplier.class, java.util.function.LongSupplier.class);
            constructor.setAccessible(true);
            var deadline = constructor.newInstance(wall.get().plusSeconds(20), Duration.ofSeconds(2),
                    (java.util.function.Supplier<Instant>) wall::get,
                    (java.util.function.LongSupplier) mono::get);
            var held = new WorkerPrivatePeerVerification.Verified(observation, deadline);
            deadline.requireLive();
            wall.set(wall.get().minusMillis(1));
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    held::claim).getStatus().getCode());
            assertThrows(IllegalStateException.class, held::claim);
            var cap = constructor.newInstance(wall.get().plusSeconds(20), Duration.ofSeconds(2),
                    (java.util.function.Supplier<Instant>) wall::get,
                    (java.util.function.LongSupplier) mono::get);
            var afterCap = new WorkerPrivatePeerVerification.Verified(observation, cap);
            mono.set(Duration.ofSeconds(2).toNanos());
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    afterCap::claim).getStatus().getCode());
        }
    }

    @Test void closingWatchCancelsActualBlockedTlsReadWithoutDeadlock() throws Exception {
        try (var f = new Fixture()) {
            f.service.blockWatch = true;
            try (var watch = f.client.watchWorkers(ROUTE, watchRequest(cursor(10, 2, 9)))) {
                var executor = Executors.newSingleThreadExecutor();
                try {
                    var result = executor.submit(() -> assertThrows(RuntimeException.class, watch::nextPage));
                    assertTrue(f.service.watchEntered.await(2, TimeUnit.SECONDS));
                    watch.close();
                    assertTrue(f.service.watchCancelled.await(2, TimeUnit.SECONDS));
                    assertNotNull(result.get(2, TimeUnit.SECONDS));
                    assertEquals(cursor(10, 2, 9), watch.lastApplied());
                } finally {
                    executor.shutdownNow();
                }
            }
        }
    }

    private static String fingerprint(Path cert) throws Exception {
        try (var input = Files.newInputStream(cert)) {
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }

    @Test void softTelemetryStandardWireEvolutionAndCodecBounds() {
        var sample = WorkerSoftTelemetry.newBuilder()
                .setMemoryPressure(org.pangrova.protocol.meta.v1.WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_LOW)
                .setCpuUtilization(0.25).setInFlightTaskCount(2).setAvailableMemoryBytes(4096)
                .addCachedFilePaths("/cache/a")
                .addTenantUsage(WorkerTenantUsage.newBuilder().setTenantId("tenant-a")
                        .setMemoryBytes(128).setActiveQueries(1))
                .setSampleSequence(1).build();
        WorkerSoftTelemetryCodec.requireSample(sample);
        // Standard protobuf evolution: duplicate singular fields last-win and unknown fields are tolerated.
        byte[] duplicate = new byte[]{0x38, 1, 0x38, 2};
        assertEquals(2, MetaWireCodec.parseBounded(duplicate, WorkerSoftTelemetry.parser(), 1024)
                .getSampleSequence());
        byte[] unknown = new byte[]{0x78, 1};
        var evolved = MetaWireCodec.parseBounded(unknown, WorkerSoftTelemetry.parser(), 1024);
        assertEquals(0, evolved.getSampleSequence());
        assertThrows(IllegalArgumentException.class, () -> MetaWireCodec.requireKnown(evolved));
        // Malformed or oversized frames still fail the bounded transport.
        assertThrows(IllegalArgumentException.class,
                () -> MetaWireCodec.parseBounded(new byte[]{0x08}, WorkerSoftTelemetry.parser(), 1024));
        assertThrows(IllegalArgumentException.class,
                () -> MetaWireCodec.parseBounded(new byte[1025], WorkerSoftTelemetry.parser(), 1024));
        for (WorkerSoftTelemetry bad : java.util.List.of(
                sample.toBuilder().setSampleSequence(0).build(),
                sample.toBuilder().setCpuUtilization(Double.NaN).build(),
                sample.toBuilder().setCpuUtilization(Double.POSITIVE_INFINITY).build(),
                sample.toBuilder().setCpuUtilization(1.01).build(),
                sample.toBuilder().setAvailableMemoryBytes(-1).build(),
                sample.toBuilder().clearCachedFilePaths().addAllCachedFilePaths(
                        java.util.Collections.nCopies(257, "/x")).build(),
                sample.toBuilder().clearCachedFilePaths().addCachedFilePaths("x".repeat(1025)).build(),
                sample.toBuilder().clearTenantUsage().addTenantUsage(WorkerTenantUsage.newBuilder()
                        .setTenantId("a").setMemoryBytes(0).setActiveQueries(0)).addTenantUsage(
                        WorkerTenantUsage.newBuilder().setTenantId("a").setMemoryBytes(0)
                                .setActiveQueries(0)).build())) {
            assertThrows(IllegalArgumentException.class, () -> WorkerSoftTelemetryCodec.requireSample(bad));
        }
    }

    @Test void latePollCannotEraseAConcurrentPublicationEvenAtTheSameWorkerSequence() throws Exception {
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(4))) {
            var member = discovery.resync(Instant.now().plusSeconds(4)).members().get("a");
            var sample = WorkerSoftTelemetry.newBuilder()
                    .setMemoryPressure(org.pangrova.protocol.meta.v1.WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_LOW)
                    .setCpuUtilization(0.25).setAvailableMemoryBytes(123456).setSampleSequence(3).build();
            f.service.softSample = sample;
            var initial = discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)).orElseThrow();
            var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                for (int mode : new int[]{2, 1, 0, 9}) {
                    // Hold A after choosing absence, unavailability, an older sequence or a valid older cut.
                    var held = new java.util.concurrent.CompletableFuture<Runnable>();
                    f.service.holdSoftReply = held;
                    f.service.softSample = mode == 9 ? sample : sample.toBuilder().setSampleSequence(2).build();
                    f.service.softReadMode = mode;
                    var slow = executor.submit(() -> discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)));
                    var release = held.get(2, TimeUnit.SECONDS);
                    f.service.holdSoftReply = null;
                    f.service.softReadMode = 0;
                    f.service.softSample = sample;
                    var fresh = discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)).orElseThrow();
                    assertEquals(initial, fresh);
                    release.run();
                    assertTrue(slow.get(2, TimeUnit.SECONDS).isEmpty());
                    assertEquals(Optional.of(fresh), discovery.placementTelemetry(member));
                    assertTrue(discovery.currentWorkerTelemetry("a").isEmpty());
                }
                f.service.softReadMode = 2;
                assertTrue(discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)).isEmpty());
                assertTrue(discovery.placementTelemetry(member).isEmpty());
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test void softTelemetryReportAndCoordinatorReadStayOnTheSelectedMetaChannel() throws Exception {
        try (var f = new Fixture(); var discovery = f.client.registryDiscovery(ROUTE, 1, 1024 * 1024, 4,
                8 * 1024 * 1024, Duration.ofSeconds(4))) {
            var view = discovery.resync(Instant.now().plusSeconds(4));
            var member = view.members().get("a");
            var sample = WorkerSoftTelemetry.newBuilder()
                    .setMemoryPressure(org.pangrova.protocol.meta.v1.WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_LOW)
                    .setCpuUtilization(0.25).setInFlightTaskCount(2).setAvailableMemoryBytes(4096)
                    .addCachedFilePaths("/cache/a")
                    .addTenantUsage(WorkerTenantUsage.newBuilder().setTenantId("tenant-a")
                            .setMemoryBytes(128).setActiveQueries(1))
                    .setSampleSequence(1).build();
            var recorded = f.client.reportWorkerSoftTelemetry(ROUTE, ReportWorkerSoftTelemetryRequest.newBuilder()
                    .setRoute(WIRE_ROUTE).setExpected(member.lease().fence().wireFence())
                    .setAbsoluteDeadline(expires()).setSample(sample).build());
            assertTrue(recorded.hasAccepted());
            assertEquals(1, f.service.softReports.get());
            assertEquals(sample, f.service.softSample);
            var heartbeat = discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)).orElseThrow();
            assertEquals(Optional.of(heartbeat), discovery.placementTelemetry(member));
            assertTrue(discovery.currentWorkerTelemetry("a").isEmpty());
            assertEquals("a", heartbeat.workerId());
            assertEquals("LOW", heartbeat.memoryPressure());
            assertEquals(0.25, heartbeat.cpuUtilization());
            assertEquals(2, heartbeat.inFlightTaskCount());
            assertEquals(4096, heartbeat.availableMemoryBytes());
            assertEquals(List.of("/cache/a"), heartbeat.cachedFilePaths());
            assertEquals(1, heartbeat.tenantUsage().size());
            assertEquals(1, f.service.softReads.get());
            // Absence and unavailable are explicit empty samples, never synthetic data.
            f.service.softReadMode = 2;
            assertTrue(discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)).isEmpty());
            assertTrue(discovery.placementTelemetry(member).isEmpty());
            f.service.softReadMode = 1;
            assertTrue(discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)).isEmpty());
            f.service.softReadMode = 0;
            // Foreign/expired/non-Ready/oversized responses fail closed at the wire boundary.
            for (int mode : new int[]{3, 4, 5, 7, 8}) {
                f.service.softReadMode = mode;
                var failure = assertThrows(RuntimeException.class,
                        () -> discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)));
                assertNotNull(failure);
            }
            f.service.softReadMode = 0;
            // Stale observed cut fails freshness validation and never publishes a sample.
            f.service.softReadMode = 6;
            assertThrows(RuntimeException.class,
                    () -> discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)));
            f.service.softReadMode = 0;
            assertEquals(Optional.of(heartbeat), discovery.readWorkerTelemetry(member, Instant.now().plusSeconds(4)));
            // Invalid request sample never reaches the service.
            int before = f.service.softReports.get();
            assertThrows(IllegalArgumentException.class, () -> f.client.reportWorkerSoftTelemetry(ROUTE,
                    ReportWorkerSoftTelemetryRequest.newBuilder().setRoute(WIRE_ROUTE)
                            .setExpected(member.lease().fence().wireFence()).setAbsoluteDeadline(expires())
                            .setSample(sample.toBuilder().setSampleSequence(0).build()).build()));
            assertEquals(before, f.service.softReports.get());
        }
    }

    @Test void workerHostReportsExactReadyFenceSoftTelemetryWithoutFencingOnAdvisoryFailure() throws Exception {
        try (var f = new Fixture()) {
            var path = Files.createDirectory(temporary.resolve("soft-telemetry-worker-process"));
            var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path);
            var executor = Executors.newSingleThreadScheduledExecutor();
            try {
                var root = new MetaRoute(new byte[]{1}, new byte[]{2},
                        "system/root-directory/v1".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 1, 1, 1);
                var host = new WorkerMetaMembershipDeployment(f.client, root, process, Duration.ofSeconds(30),
                        Duration.ofSeconds(4), Duration.ofSeconds(2), executor);
                var local = process.identity();
                var request = new org.pangrova.protocol.rest.worker.WorkerRegistrationRequest("a", "worker.example",
                        8090, 8091, 0, 2, null, List.of(), "NATIVE",
                        org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.encode(
                                org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory()), 0,
                        new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                                local.ownershipDomainId(), local.incarnationId()));
                var ready = host.register(request, java.util.Optional.empty());
                var sample = WorkerSoftTelemetry.newBuilder()
                        .setMemoryPressure(org.pangrova.protocol.meta.v1.WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_HIGH)
                        .setCpuUtilization(0.5).setInFlightTaskCount(1).setAvailableMemoryBytes(1024)
                        .addCachedFilePaths("/cache/a").setSampleSequence(1).build();
                host.reportSoftTelemetry(ready, sample);
                assertEquals(1, f.service.softReports.get());
                assertEquals(sample, f.service.softSample);
                f.service.softReportMode = 1;
                assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(StatusRuntimeException.class,
                        () -> host.reportSoftTelemetry(ready, sample)).getStatus().getCode());
                f.service.softReportMode = 2;
                assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                        () -> host.reportSoftTelemetry(ready, sample)).getStatus().getCode());
                assertTrue(host.admissionOpen());
                host.beginDrain();
                host.unregisterAfterDrain();
                host.close();
            } finally {
                executor.shutdownNow();
                process.closeAfterDrain(() -> {});
            }
        }
    }

}
