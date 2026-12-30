package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.CapabilityDescriptor;
import org.pangrova.protocol.v2.CapabilityKind;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.ExecutionPlacement;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort.InputRequest;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.LanceBlobStageControlCodec;
import org.pangrova.protocol.catalog.LanceBlobStageMemberCodec;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceBlobStageMemberRequest;
import org.pangrova.protocol.v2.LanceBlobStageMemberResult;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.ExecutionError;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.catalog.enums.LanceBlobRetirementState;

/** Real loopback metadata transport; the authority/SDK inventory are recording fixtures, not Native execution. */
class LanceBlobStageDispatcherTest {
    private static final long INPUT_BYTES = 4096;
    private static final String INTENT = "4a".repeat(32);
    private static final String MANIFEST = "_pangrova/prepared/" + INTENT + ".manifest";
    private static final UUID TX = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
    private static final LanceBlobStageEvidence.Expected GRANT = new LanceBlobStageEvidence.Expected(
            TX, 1234567, 65536, 65536);

    @Test
    void originalDispatchReopensSameWorkerAfterUnknownOutcomeAndPersistsExactlyOneInventory() throws Exception {
        var authority = new RecordingAuthority();
        var calls = java.util.Collections.synchronizedList(new ArrayList<RuntimeCommandType>());
        var requests = java.util.Collections.synchronizedList(new ArrayList<LanceBlobStageControlRequest>());
        var sourceAcks = new java.util.concurrent.ConcurrentHashMap<Integer, ExactObjectRevision>();
        var retireAcks = new java.util.concurrent.atomic.AtomicInteger();
        var ackUnavailable = new java.util.concurrent.atomic.AtomicBoolean();
        var ackCleared = new java.util.concurrent.atomic.AtomicBoolean();
        var candidateRequests = java.util.Collections.synchronizedList(new ArrayList<LanceBlobCandidateObserveRequest>());
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var observerServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        HttpHandler stageAndReadFixture = exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE) {
                    assertThat(exchange.getLocalAddress().getPort()).isEqualTo(observerServer.getAddress().getPort());
                    var candidate = command.getPayload().unpack(LanceBlobCandidateObserveRequest.class);
                    LanceBlobCandidateCodec.requireRequest(candidate);
                    candidateRequests.add(candidate);
                    var selection = candidate.getSelection();
                    assertThat(selection.getRetirementResponseSha256())
                            .isEqualTo(ProtocolChecksums.sha256(authority.retirement).getDigest());
                    var observed = LanceBlobCandidateObserveResult.newBuilder()
                            .setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()).getDigest())
                            .setInventorySha256(inventory().getInventorySha256())
                            .setPhysicalSchemaSha256(inventory().getPhysicalSchemaSha256())
                            .setSemanticSchemaSha256(inventory().getSemanticSchemaSha256())
                            .addFieldRows(LanceBlobCandidateObserveResult.FieldRows.newBuilder()
                                    .setFieldId(0).setRowsSha256(bytes("93".repeat(32))))
                            .setRows(inventory().getRows())
                            .setOriginalObserver(candidate.getOriginalObserver())
                            .setSdkJoined(true).build();
                    byte[] body = RuntimeCommandResponse.newBuilder().setSuccess(true)
                            .setPayload(Any.pack(observed)).build().toByteArray();
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    return;
                }
                if (LanceBlobStageMemberCodec.isMemberCommand(command.getCommandType())) {
                    boolean verify = command.getCommandType()
                            == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY;
                    assertThat(exchange.getLocalAddress().getPort())
                            .isEqualTo((verify ? observerServer : server).getAddress().getPort());
                    calls.add(command.getCommandType());
                    var request = command.getPayload().unpack(LanceBlobStageMemberRequest.class);
                    var target = LanceBlobStageMemberCodec.requireRequest(command.getCommandType(), request);
                    int ordinal = request.getOrdinal();
                    var reply = RuntimeCommandResponse.newBuilder();
                    int status = 200;
                    if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT) {
                        assertThat(authority.reopenBlobMember(reservation(), ordinal).state())
                                .isEqualTo(CatalogWriteObjectState.STARTED);
                        assertThat(sourceAcks.put(ordinal, target.acknowledged("original-version-" + ordinal))).isNull();
                        if (ordinal == 0) {
                            status = 500;
                            reply.setError(ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_INTERNAL)
                                    .setMessage("original provider ACK response unavailable"));
                        }
                    }
                    if (status == 200) {
                        var receipt = sourceAcks.get(ordinal);
                        var state = LanceBlobStageMemberResult.State.ACKNOWLEDGED;
                        if (command.getCommandType()
                                == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY) {
                            assertThat(authority.reopenBlobMember(reservation(), ordinal).acknowledged())
                                    .contains(receipt);
                            assertThat(ObjectRevisionCodec.decode(request.getAcknowledgedRevision())).isEqualTo(receipt);
                            state = LanceBlobStageMemberResult.State.VERIFIED;
                        }
                        reply.setSuccess(true).setPayload(Any.pack(LanceBlobStageMemberResult.newBuilder()
                                .setInvocationId(request.getStage().getInvocationId())
                                .setRequestSha256(request.getStage().getRequestSha256()).setOrdinal(ordinal)
                                .setState(state).setSha256(request.getMember().getSha256())
                                .setRevision(ObjectRevisionCodec.encode(receipt)).build()));
                    }
                    byte[] memberBytes = reply.build().toByteArray();
                    exchange.sendResponseHeaders(status, memberBytes.length);
                    exchange.getResponseBody().write(memberBytes);
                    return;
                }
                assertThat(exchange.getLocalAddress().getPort()).isEqualTo(server.getAddress().getPort());
                var request = command.getPayload().unpack(LanceBlobStageControlRequest.class);
                LanceBlobStageControlCodec.requireRequest(command.getCommandType(), request);
                calls.add(command.getCommandType());
                requests.add(request);
                var response = RuntimeCommandResponse.newBuilder();
                int status;
                if (calls.size() == 1) {
                    // The original stage may have finished but its response is
                    // not confirmed. Recovery will only observe the same SDK owner.
                    status = 500;
                    response.setError(ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_INTERNAL)
                            .setMessage("original response unavailable"));
                } else if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE) {
                    status = 200;
                    response.setSuccess(true).setPayload(Any.pack(LanceBlobStageControlResult.newBuilder()
                            .setInvocationId(request.getInvocationId()).setRequestSha256(request.getRequestSha256())
                            .setState(LanceBlobStageControlResult.State.PRESENT).setInventory(inventory()).build()));
                } else if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE) {
                    status = 200;
                    response.setSuccess(true).setPayload(Any.pack(LanceBlobStageControlResult.newBuilder()
                            .setInvocationId(request.getInvocationId()).setRequestSha256(request.getRequestSha256())
                            .setState(LanceBlobStageControlResult.State.RETIRED).build()));
                } else if (retireAcks.incrementAndGet() <= 2 || ackUnavailable.get()) {
                    status = 500;
                    response.setError(ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_INTERNAL)
                            .setMessage("retirement cache acknowledgement outcome unavailable"));
                } else {
                    status = 200;
                    var state = ackCleared.getAndSet(true) ? LanceBlobStageControlResult.State.ABSENT
                            : LanceBlobStageControlResult.State.ACKNOWLEDGED;
                    response.setSuccess(true).setPayload(Any.pack(LanceBlobStageControlResult.newBuilder()
                            .setInvocationId(request.getInvocationId()).setRequestSha256(request.getRequestSha256())
                            .setState(state).build()));
                }
                byte[] bytes = response.build().toByteArray();
                exchange.sendResponseHeaders(status, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        };
        server.createContext("/v1/native-dataset/control", stageAndReadFixture);
        observerServer.createContext("/v1/native-dataset/control", stageAndReadFixture);
        server.start();
        observerServer.start();
        try (var client = new NativeDatasetControlClient("fixture-internal-credential")) {
            var dispatcher = new LanceBlobStageDispatcher(authority, client);
            var reservation = reservation();
            var execution = new LanceBlobStageDispatcher.Execution(
                    CatalogExecutionBinding.newBuilder().setCatalogName("warehouse").build(),
                    SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer").build(),
                    ExecutionOwnerIdentity.newBuilder().setOwnerId("owner").setOwnerIncarnation("incarnation")
                            .setFencingToken(1).build(), 1, System.currentTimeMillis() + 30_000);
            var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1/native-dataset/control");
            var observerEndpoint = URI.create("http://127.0.0.1:" + observerServer.getAddress().getPort()
                    + "/v1/native-dataset/control");
            Function<URI, URI> observer = producer -> {
                assertThat(producer).isEqualTo(endpoint);
                return observerEndpoint;
            };
            var observerTarget = candidateObserver(observer);
            assertThat(dispatcher.reconcileRetirement(reservation, execution, () -> {})).isEmpty();
            assertThat(calls).isEmpty();
            var disabled = stageWorker("disabled", observerEndpoint.getPort(), 0);
            var small = stageWorker("small", 8081, INPUT_BYTES - 1);
            var eligible = stageWorker("stage", endpoint.getPort(), INPUT_BYTES);
            var alias = TestWorkerInfoBuilder.active("alias", "127.0.0.1", observerEndpoint.getPort(), 9090,
                    eligible.workerExecutionIdentity());
            var sameEndpoint = stageWorker("same-port", endpoint.getPort(), 0);
            for (var unavailable : List.of(
                    List.of(disabled, small, eligible.withHealthState(HealthState.DECOMMISSIONING)),
                    List.of(eligible), List.of(eligible, disabled.withHealthState(HealthState.DECOMMISSIONING)),
                    List.of(eligible, alias), List.of(eligible, sameEndpoint))) {
                assertThatThrownBy(() -> dispatcher.completePublication(reservation, GRANT, execution,
                        bytes -> WorkerNativeDatasetControl.selectBlobStageProducer(unavailable, bytes),
                        observerTarget, () -> {})).isInstanceOf(NativeDatasetWorkerUnavailableException.class);
                assertThat(authority.issues).isZero();
                assertThat(calls).isEmpty();
            }
            // Only the producer needs the Arrow input cache, an independent observer can have it disabled.
            var first = dispatcher.complete(reservation, GRANT, execution,
                    bytes -> WorkerNativeDatasetControl.selectBlobStageProducer(
                            List.of(disabled, small, eligible), bytes), observerTarget, () -> {});
            assertThat(first).isEmpty();
            assertThat(authority.issues).isEqualTo(1);
            var second = dispatcher.prepare(reservation, GRANT, execution,
                    bytes -> { throw new AssertionError("original Worker must be reused"); }, () -> {});
            assertThat(second.orElseThrow().evidence().inventory()).isEqualTo(inventory());
            assertThat(authority.observations).isEqualTo(1);
            assertThat(dispatcher.prepare(reservation, GRANT, execution,
                    bytes -> { throw new AssertionError("durable stage inventory must be reopened"); }, () -> {}))
                    .isPresent();
            assertThat(calls).containsExactly(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE);
            assertThat(requests.get(0).hasInput()).isTrue();
            assertThat(requests.get(1).hasInput()).isFalse();
            assertThat(requests.get(0).getInvocationId()).isEqualTo(requests.get(1).getInvocationId());
            assertThat(requests.get(0).getRequestSha256()).isEqualTo(requests.get(1).getRequestSha256());
            assertThat(authority.issues).isEqualTo(1);
            // Only the producer is currently available: preserve the original reserved cohort.
            int beforeObserverJoins = calls.size();
            assertThat(dispatcher.transferMembers(reservation, execution, original -> original, () -> {})).isEmpty();
            assertThat(authority.reopenBlobMember(reservation, 0).state()).isEqualTo(CatalogWriteObjectState.RESERVED);
            assertThat(calls).hasSize(beforeObserverJoins);
            assertThat(dispatcher.transferMembers(reservation, execution, observer, () -> {})).isEmpty();
            assertThat(authority.reopenBlobMember(reservation, 0).state()).isEqualTo(CatalogWriteObjectState.STARTED);
            assertThat(dispatcher.transferMembers(reservation, execution, observer, () -> {})).isPresent();
            assertThat(authority.memberStarts).isEqualTo(4);
            assertThat(authority.memberAcks).isEqualTo(4);
            assertThat(authority.memberVerifications).isEqualTo(4);
            assertThat(calls.stream().filter(type -> type
                    == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT).count()).isEqualTo(4);
            assertThat(calls.stream().filter(type -> type
                    == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE).count()).isEqualTo(1);
            assertThat(dispatcher.transferMembers(reservation, execution, observer, () -> {})).isPresent();
            assertThat(dispatcher.observeCandidate(reservation, execution, observerTarget, () -> {})).isEmpty();
            assertThat(candidateRequests).isEmpty();
            int beforeRetire = calls.size();
            var retired = dispatcher.retire(reservation, execution, () -> {}).orElseThrow();
            assertThat(retired.progress().state()).isEqualTo(LanceBlobRetirementState.UNRESOLVED);
            assertThat(retired.progress().attempts()).isEqualTo(2);
            assertThat(retired.progress().replayCacheClosed()).isFalse();
            assertThat(authority.retirement).isEqualTo(retired.receipt());
            var reentered = dispatcher.reconcileRetirement(reservation, execution, () -> {}).orElseThrow();
            assertThat(reentered.state()).isEqualTo(LanceBlobRetirementState.ACKNOWLEDGED);
            assertThat(reentered.replayCacheClosed()).isTrue();
            assertThat(reentered.invocationId()).isEqualTo(retired.progress().invocationId());
            assertThat(reentered.retirementSha256()).isEqualTo(retired.progress().retirementSha256());
            assertThat(reentered.requestSha256()).isEqualTo(retired.progress().requestSha256());
            var recovered = dispatcher.retire(reservation, execution, () -> {}).orElseThrow();
            assertThat(recovered.receipt()).isEqualTo(retired.receipt());
            assertThat(recovered.progress().state()).isEqualTo(LanceBlobRetirementState.ABSENT);
            assertThat(recovered.progress().replayCacheClosed()).isTrue();
            assertThat(recovered.candidate()).isEqualTo(retired.candidate());
            assertThat(recovered.candidate().inventory()).isEqualTo(inventory());
            assertThat(recovered.candidate().manifest().getRelativePath()).isEqualTo(MANIFEST);
            assertThat(recovered.candidate().transaction().getRelativePath())
                    .isEqualTo("_transactions/0-" + TX + ".txn");
            assertThat(recovered.candidate().dataAndMedia()).extracting(receipt -> receipt.getRelativePath())
                    .containsExactly("_blobs/media", "data/part.lance");
            assertThat(recovered.candidate().manifest().getRevision())
                    .isEqualTo(ObjectRevisionCodec.encode(
                            authority.reopenBlobMember(reservation, 1).acknowledged().orElseThrow()));
            assertThat(calls.subList(beforeRetire, calls.size())).containsExactly(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT);
            assertThat(requests.get(4).getRetirementResponseSha256())
                    .isEqualTo(ProtocolChecksums.sha256(retired.receipt()).getDigest());
            assertThat(authority.retirements).isEqualTo(1);
            // Candidate re-open may also wait for a second process without changing the retired proof.
            assertThat(dispatcher.observeCandidate(reservation, execution, candidateObserver(original -> original), () -> {})).isEmpty();
            assertThat(candidateRequests).isEmpty();
            assertThat(authority.retirement).isEqualTo(retired.receipt());
            var observed = dispatcher.observeCandidate(reservation, execution, observerTarget, () -> {}).orElseThrow();
            assertThat(observed.getRows()).isEqualTo(inventory().getRows());
            assertThat(observed.getSdkJoined()).isTrue();
            assertThat(candidateRequests).hasSize(1);
            assertThat(authority.observer.firstDispatch()).isTrue();
            assertThat(candidateRequests.get(0).getOriginalObserver().getInvocationId())
                    .isEqualTo(authority.observer.invocation().invocationId());
            var selected = candidateRequests.get(0).getSelection();
            assertThat(selected.getManifest()).isEqualTo(recovered.candidate().manifest());
            assertThat(selected.getTransaction()).isEqualTo(recovered.candidate().transaction());
            assertThat(selected.getDataAndMediaList()).isEqualTo(recovered.candidate().dataAndMedia());
            assertThat(selected.getMetadataBudgetBytes()).isEqualTo(GRANT.metadataBytes());
            assertThat(authority.candidateObservation.observerEndpoint()).isEqualTo(observerEndpoint.toString());
            assertThat(dispatcher.observeCandidate(reservation, execution,
                    ignored -> { throw new AssertionError("Completed durable candidate must be reopened"); },
                    () -> {}))
                    .contains(observed);
            assertThat(candidateRequests).hasSize(1);
            ackUnavailable.set(true);
            int attemptsBeforeReplay = retireAcks.get();
            assertThat(dispatcher.complete(reservation, GRANT, execution,
                    bytes -> { throw new AssertionError("Candidate recovery must not schedule another Worker"); },
                    ignored -> { throw new AssertionError("Candidate must reuse its independent observation"); },
                    () -> {})).contains(observed);
            assertThat(retireAcks.get() - attemptsBeforeReplay).isEqualTo(2);
            // Permanent unreachability is not a successful ACK, but it does not invalidate
            // the already joined durable candidate or require rerunning the SDK.
            assertThat(candidateRequests).hasSize(1);
            ackUnavailable.set(false);
            assertThat(dispatcher.completePublication(reservation, GRANT, execution,
                    bytes -> { throw new AssertionError("Retired candidate must not schedule another Worker"); },
                    ignored -> { throw new AssertionError("Retired candidate must reuse its observation"); },
                    () -> {})).hasValueSatisfying(prepared -> {
                        assertThat(prepared.rows()).isEqualTo(observed.getRows());
                        assertThat(prepared.candidate().manifestRelativePath()).isEqualTo(MANIFEST);
                    });
        } finally {
            server.stop(0);
            observerServer.stop(0);
        }
    }

    @Test
    void registeredIndependentWorkerIsSelectedEvenWhenProducerHasLowerLoad() {
        var initial = TestWorkerInfoBuilder.withLoad("first", "host-a", 8080, 9090, 0);
        var second = TestWorkerInfoBuilder.withLoad("second", "host-b", 8080, 9090, 2);
        var third = TestWorkerInfoBuilder.withLoad("third", "host-c", 8080, 9090, 5);
        var draining = TestWorkerInfoBuilder.withState("departing", "host-d", 8080, 9090,
                HealthState.DECOMMISSIONING);
        var producer = URI.create("http://host-a:8080/v1/native-dataset/control");
        var next = URI.create("http://host-b:8080/v1/native-dataset/control");
        assertThat(WorkerNativeDatasetControl.selectIndependentObserver(List.of(initial, second, third, draining), producer))
                .isEqualTo(next);
        assertThat(WorkerNativeDatasetControl.selectIndependentObserver(List.of(second, third), producer)).isEqualTo(next);
        var duplicate = TestWorkerInfoBuilder.active("duplicate", "host-a", 8080, 9090,
                second.workerExecutionIdentity());
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectIndependentObserver(
                List.of(initial, duplicate, second), producer))
                .isInstanceOf(NativeDatasetWorkerUnavailableException.class);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectIndependentObserver(List.of(initial, draining), producer))
                .isInstanceOf(NativeDatasetWorkerUnavailableException.class);
    }

    private static WorkerInfo stageWorker(String id, int port, long capacity) {
        var inventory = TestWorkerInfoBuilder.canonicalInventory().toBuilder();
        // The function exporter has no local cache. A cache-enabled Worker also
        // registers the overlay descriptor before it can advertise a ceiling.
        if (capacity > 0) {
            inventory.addCapabilities(CapabilityDescriptor.newBuilder()
                    .setRef(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef().toBuilder()
                            .setImplementationBuildId("native-test"))
                    .setKind(CapabilityKind.CAPABILITY_KIND_MATERIALIZER)
                    .setPlacement(ExecutionPlacement.EXECUTION_PLACEMENT_NATIVE)
                    .addExecutionModes(ExecutionMode.EXECUTION_MODE_BATCH)
                    .setRequiredPrivilege("SELECT")
                    .setLimits(CapabilityLimits.newBuilder().setMaxInputBytes(capacity).setMaxOutputBytes(capacity))
                    .addSupportedArtifactFormats(BuiltInCapabilityCatalog.generatedValuesArtifactFormat()
                            .toBuilder().setWriterBuildId("native-test")))
                    .setImmutableArtifactCacheCapacityBytes(capacity);
        }
        return new WorkerInfo(id, "127.0.0.1", port, 9090, 0, HealthState.ACTIVE, MemoryPressure.NONE,
                0.0, capacity == INPUT_BYTES ? 2 : 0, 1024L * 1024 * 1024, java.time.Instant.now(), 1.0, null, 2,
                null, List.of(), null, inventory.build(), 0, TestWorkerInfoBuilder.executionIdentity(id));
    }

    private static SourcePublicationReservation reservation() {
        var state = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")), "id",
                "s3://bucket/warehouse/set", 1, 1, 0, 0, bytes("ab".repeat(32)).toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(state, "ordinary", INTENT, MANIFEST, Optional.empty(), "11".repeat(32));
    }

    private static LanceBlobStageInventory inventory() {
        return LanceBlobStageInventory.newBuilder().setPublicationIntentSha256(bytes(INTENT))
                .setTransactionUuid(bytes("102030405060708090a0b0c0d0e0f001")).setTimestampNanos(1234567)
                .setVersion(1).setRows(4).addBlobFieldIds(0).setTotalBytes(40)
                .setInventorySha256(bytes("c6d3d6904d0519156ec59bba8dffb051d67bc5f9e55342cb162e479aef61242e"))
                .setPhysicalSchemaSha256(bytes("ab".repeat(32))).setSemanticSchemaSha256(bytes("ef".repeat(32)))
                .addMembers(member(Member.Role.MEDIA, "_blobs/media", "hello media"))
                .addMembers(member(Member.Role.MANIFEST, MANIFEST, "manifest"))
                .addMembers(member(Member.Role.TRANSACTION, "_transactions/0-" + TX + ".txn", "transaction"))
                .addMembers(member(Member.Role.DATA, "data/part.lance", "lance data")).build();
    }

    private static Member member(Member.Role role, String path, String data) {
        byte[] payload = data.getBytes(StandardCharsets.UTF_8);
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(payload.length)
                .setSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(payload))).build();
    }

    private static ByteString bytes(String hex) { return ByteString.copyFrom(HexFormat.of().parseHex(hex)); }

    private static Function<URI, LanceBlobStageDispatcher.ObserverTarget> candidateObserver(
            Function<URI, URI> endpoint) {
        var identity = org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000005")
                .setIncarnationId("00000000-0000-0000-0000-000000000006").build();
        return producer -> new LanceBlobStageDispatcher.ObserverTarget(endpoint.apply(producer), identity);
    }

    private static final class RecordingAuthority implements LanceBlobStageAuthority {
        private StageGrant original;
        private LanceBlobStageEvidence evidence;
        private int issues;
        private int observations;
        private byte[] retirement;
        private int retirements;
        private ObservedCandidate candidateObservation;
        private ObserverGrant observer;
        private final java.util.Map<Integer, Progress> members = new java.util.concurrent.ConcurrentHashMap<>();
        private int memberStarts;
        private int memberAcks;
        private int memberVerifications;

        @Override public InputRequest originalBlobInputRequest(
                SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected) {
            var wire = LanceBlobStageInputRequest.newBuilder().setPublicationIntentSha256(bytes(INTENT))
                    .setTransactionUuid(bytes("102030405060708090a0b0c0d0e0f001")).setTimestampNanos(1234567)
                    .setStageBytes(expected.stageBytes()).setMetadataBytes(expected.metadataBytes())
                    .setRows(4).setInputObjectBytes(INPUT_BYTES).build();
            return new InputRequest(
                    wire, reservation.base().datasetUri());
        }
        @Override public StageGrant issueBlobStage(SourcePublicationReservation reservation,
                LanceBlobStageEvidence.Expected expected, String endpoint, byte[] digest) {
            issues++;
            original = new StageGrant(new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                    "12".repeat(16), 0, "", endpoint, digest), expected, true);
            return original;
        }
        @Override public Optional<StageGrant> reopenBlobStage(SourcePublicationReservation reservation) {
            return Optional.ofNullable(original).map(value -> new StageGrant(value.invocation(), value.expected(), false));
        }
        @Override public LanceBlobStageEvidence observeBlobStage(SourcePublicationReservation reservation,
                SourcePrepareInvocation invocation, byte[] response) {
            assertThat(invocation.invocationId()).isEqualTo(original.invocation().invocationId());
            observations++;
            evidence = LanceBlobStageEvidence.verify(reservation, original.expected(), response);
            return evidence;
        }
        @Override public Optional<LanceBlobStageEvidence> reopenBlobInventory(SourcePublicationReservation reservation) {
            return Optional.ofNullable(evidence);
        }
        @Override public Progress reopenBlobMember(SourcePublicationReservation reservation, int ordinal) {
            return members.getOrDefault(ordinal, new Progress(ordinal, CatalogWriteObjectState.RESERVED, Optional.empty()));
        }
        @Override public void startBlobMember(SourcePublicationReservation reservation, int ordinal) {
            assertThat(reopenBlobMember(reservation, ordinal).state()).isEqualTo(CatalogWriteObjectState.RESERVED);
            members.put(ordinal, new Progress(ordinal, CatalogWriteObjectState.STARTED, Optional.empty()));
            memberStarts++;
        }
        @Override public void acknowledgeBlobMember(SourcePublicationReservation reservation, int ordinal,
                ExactObjectRevision revision) {
            assertThat(reopenBlobMember(reservation, ordinal).state()).isEqualTo(CatalogWriteObjectState.STARTED);
            members.put(ordinal, new Progress(ordinal, CatalogWriteObjectState.ACKNOWLEDGED, Optional.of(revision)));
            memberAcks++;
        }
        @Override public Optional<ExactObjectRevision> acknowledgedBlobMember(SourcePublicationReservation reservation,
                int ordinal) { return reopenBlobMember(reservation, ordinal).acknowledged(); }
        @Override public LanceBlobStageAuthority.Member confirmBlobMember(SourcePublicationReservation reservation,
                int ordinal, ExactObjectRevision revision, String digest) {
            assertThat(reopenBlobMember(reservation, ordinal).acknowledged()).contains(revision);
            members.put(ordinal, new Progress(ordinal, CatalogWriteObjectState.VERIFIED, Optional.of(revision)));
            memberVerifications++;
            return new LanceBlobStageAuthority.Member(ordinal, new CatalogObjectMembership.ExactReceipt(
                    reservation.base().datasetUri() + "/" + evidence.inventory().getMembers(ordinal).getRelativePath(),
                    revision, digest));
        }
        @Override public LanceBlobStageEvidence.StageReceipts verifiedBlobStage(SourcePublicationReservation reservation) {
            var receipts = new ArrayList<CatalogObjectMembership.ExactReceipt>();
            for (int i = 0; i < evidence.inventory().getMembersCount(); i++) {
                var member = evidence.inventory().getMembers(i);
                var progress = reopenBlobMember(reservation, i);
                assertThat(progress.state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
                receipts.add(new CatalogObjectMembership.ExactReceipt(
                        reservation.base().datasetUri() + "/" + member.getRelativePath(),
                        progress.acknowledged().orElseThrow(), HexFormat.of().formatHex(member.getSha256().toByteArray())));
            }
            return evidence.verifyReceipts(receipts.iterator());
        }
        @Override public byte[] retireBlobStage(SourcePublicationReservation reservation,
                SourcePrepareInvocation invocation, byte[] response) {
            assertThat(invocation.invocationId()).isEqualTo(original.invocation().invocationId());
            retirements++;
            retirement = response.clone();
            return retirement.clone();
        }
        @Override public Optional<byte[]> reopenBlobRetirement(SourcePublicationReservation reservation) {
            return Optional.ofNullable(retirement).map(byte[]::clone);
        }
        @Override public ObserverGrant issueBlobCandidateObserver(SourcePublicationReservation reservation,
                LanceBlobCandidateCodec.OriginalObserverCall call, String endpoint) {
            if (observer != null) return new ObserverGrant(observer.invocation(), false);
            var candidate = evidence.candidate(verifiedBlobStage(reservation));
            var selection = LanceBlobCandidateCodec.selection(candidate, GRANT, retirement);
            assertThat(call.matches(reservation, original, selection)).isTrue();
            observer = new ObserverGrant(new SourcePrepareInvocation(reservation.executionId(),
                    reservation.fingerprint(), "bc".repeat(16), 0, "", endpoint, call.sha256()), true);
            return observer;
        }

        @Override public Optional<ObserverGrant> reopenBlobCandidateObserver(SourcePublicationReservation reservation) {
            return Optional.ofNullable(observer).map(value -> new ObserverGrant(value.invocation(), false));
        }

        @Override public ObservedCandidate observeBlobCandidate(SourcePublicationReservation reservation,
                SourcePrepareInvocation invocation, LanceBlobCandidateCodec.OriginalObserverCall call,
                byte[] originalObservation) {
            assertThat(invocation.invocationId()).isEqualTo(observer.invocation().invocationId());
            var candidate = evidence.candidate(verifiedBlobStage(reservation));
            var selection = LanceBlobCandidateCodec.selection(candidate, GRANT, retirement);
            assertThat(call.matches(reservation, original, selection)).isTrue();
            var result = LanceBlobCandidateCodec.requireOriginalResult(selection, originalObservation);
            LanceBlobCandidateCodec.requireResult(call.issue(invocation), result);
            candidateObservation = new ObservedCandidate(candidate, invocation.workerEndpoint(), result);
            return candidateObservation;
        }

        @Override public Optional<ObservedCandidate> reopenBlobCandidate(SourcePublicationReservation reservation) {
            return Optional.ofNullable(candidateObservation);
        }

        @Override public org.pangrova.connector.api.metadata.PreparedSourcePublication prepareBlobPublication(
                SourcePublicationReservation reservation) {
            var candidate = reopenBlobCandidate(reservation).orElseThrow();
            var base = reservation.base();
            var manifest = verifiedBlobStage(reservation).manifest();
            var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                    "catalog", "incarnation", 1);
            var prepared = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                    deployment, base.key().tenant(), base.tableId(), base.generation(), base.datasetUri(),
                    candidate.candidate().inventory().getVersion(), reservation.manifestRelativePath(),
                    HexFormat.of().parseHex(manifest.sha256()), base.schemaSha256(), manifest.revision().sizeBytes(),
                    "V2", reservation.fingerprint(), deployment.revision(), reservation.exactRevisionScopeSha256());
            // The recording authority exercises RPC sequencing only. The
            // inventory, seal and conditional publication require the original file authority.
            return new org.pangrova.connector.api.metadata.PreparedSourcePublication(
                    prepared, candidate.observation().getRows(),
                    candidate.candidate().inventory().getMembersCount(), bytes("11".repeat(32)).toByteArray(), "");
        }
    }
}
