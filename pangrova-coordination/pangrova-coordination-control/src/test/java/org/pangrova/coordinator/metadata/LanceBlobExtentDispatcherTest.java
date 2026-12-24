package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.ExtentPrefix;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.Member;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObserverGrant;
import org.pangrova.protocol.catalog.LanceBlobStageRetirement;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.Progress;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.StageGrant;
import org.pangrova.protocol.catalog.LanceBlobStageControlCodec;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobStageMemberCodec;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobLegacyMemberOrigin;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageMemberRequest;
import org.pangrova.protocol.v2.LanceBlobStageMemberResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real original dispatcher loopback; exact SDK/provider evidence is a recording fixture, not Native execution. */
class LanceBlobExtentDispatcherTest {
    private static final String OLD = Sha256Digests.sha256Hex("old");
    private static final String NEXT = Sha256Digests.sha256Hex("next");
    private static final String SCOPE = Sha256Digests.sha256Hex("scope");
    private static final UUID TX = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
    private static final LanceBlobStageEvidence.Expected GRANT =
            new LanceBlobStageEvidence.Expected(TX, 1234567, 65536, 2 * 1024 * 1024);

    @Test
    void terminalPackUsesOneOriginalStartAndIndependentVerifierAfterLocalFinalization() throws Exception {
        exercise(false);
    }

    @Test
    void uncertainPackStartOnlyObservesOriginalOwnerAndNeverReputs() throws Exception {
        exercise(true);
    }

    @Test
    void exactRetirementAndIndependentExtentObservationPrecedePreparation() throws Exception {
        exerciseObserver("positive");
    }

    @Test
    void lostObserverResponseNeverResendsOrPrepares() throws Exception {
        exerciseObserver("lost");
    }

    @Test
    void wrongIndependentRootNeverPreparesOrResends() throws Exception {
        exerciseObserver("wrong");
    }

    private static CatalogExecutionBinding catalog() {
        return CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(3)
                .setConfigurationFingerprint(ProtocolChecksums.sha256("configuration".getBytes(StandardCharsets.UTF_8)))
                .build();
    }

    private static LanceReadObjectReceipt wireReceipt(String path, ExactReceipt receipt) {
        return LanceReadObjectReceipt.newBuilder().setRelativePath(path)
                .setRevision(ObjectRevisionCodec.encode(receipt.revision()))
                .setContentSha256(ProtocolChecksums.sha256(new byte[0]).toBuilder()
                        .setDigest(ByteString.fromHex(receipt.sha256()))).build();
    }

    private static LanceBlobAppendBase legacyParent(SourcePublicationReservation reservation) {
        var snapshot = reservation.baseSnapshot().orElseThrow();
        var path = snapshot.manifestRelativePath();
        var manifest = new ExactReceipt(snapshot.datasetUri() + "/" + path,
                new ExactObjectRevision(StorageType.S3, SCOPE, "db/t/" + path, "manifest-old", snapshot.manifestSize()),
                HexFormat.of().formatHex(snapshot.manifestSha256()));
        var prior = new ExactReceipt(snapshot.datasetUri() + "/data/old.lance",
                new ExactObjectRevision(StorageType.S3, SCOPE, "db/t/data/old.lance", "old-exact", 20),
                Sha256Digests.sha256Hex("old-data"));
        var scope = new CatalogObjectMembership.Scope(SCOPE, snapshot.datasetUri());
        var exact = CatalogObjectMembership.retained(scope, List.of(prior.toMembershipReceipt(scope)).iterator());
        var membership = ProtocolChecksums.sha256(new byte[0]).toBuilder()
                .setDigest(ByteString.fromHex(exact.digest(scope))).build();
        return LanceBlobAppendBase.newBuilder().setSnapshot(SourceSnapshotCodec.encode(snapshot, catalog()))
                .setReceipts(LancePartitionReadReceipts.newBuilder().setManifest(wireReceipt(path, manifest))
                        .addObjects(wireReceipt("data/old.lance", prior)).setCompleteDataObjects(1)
                        .setCompleteMembershipSha256(membership).setSelectedMembershipSha256(membership))
                .setRows(reservation.base().rows()).setSemanticSchemaSha256(digest("semantic"))
                .setBlobFieldId(0).setFieldRowsSha256(digest("old rows"))
                .addLegacyOrigins(LanceBlobLegacyMemberOrigin.newBuilder().setRelativePath("data/old.lance")
                        .setRole(3).setCreatedVersion(snapshot.version())
                        .setCreatedIntentSha256(ByteString.fromHex(snapshot.membershipId()))).build();
    }

    @Test
    void directGenesisRequiresIndependentObservationWithoutFabricatedParent() throws Exception {
        exerciseObserver("positive", true);
        exerciseObserver("lost", true);
        exerciseObserver("wrong", true);
    }

    @Test
    void directGenesisUsesOneOriginalProducerPrepareAndNoSyntheticParent() throws Exception {
        var reservation = creationReservation();
        var origin = LanceBlobExtentProfile.genesis(reservation, catalog());
        var wire = org.pangrova.protocol.v2.LanceBlobStageInputRequest.newBuilder()
                .setClosureProfileValue(2).setCreateReservation(origin.reservation())
                .setPublicationIntentSha256(ByteString.fromHex(NEXT))
                .setTransactionUuid(ByteString.fromHex("102030405060708090a0b0c0d0e0f001"))
                .setTimestampNanos(GRANT.timestampNanos()).setStageBytes(GRANT.stageBytes())
                .setMetadataBytes(GRANT.metadataBytes()).setRows(1).setInputObjectBytes(16)
                .setAllocation(org.pangrova.protocol.v2.OriginalArrowInputAllocation.newBuilder()
                        .setMaximumRows(4096).setDatasetSchemaFenceSha256(
                                ProtocolChecksums.sha256("schema".getBytes(StandardCharsets.UTF_8)))).build();
        var original = new org.pangrova.protocol.catalog.LanceOriginalInputCohort.InputRequest(
                wire, reservation.base().datasetUri());
        var initial = LanceBlobExtentStageSeal.initial(reservation, GRANT, origin, initialWire(true).toByteArray());
        var calls = new AtomicInteger();
        var issued = new AtomicReference<StageGrant>();
        var durable = new AtomicReference<LanceBlobStageInventory>();
        var producer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var endpoint = endpoint(producer);
        var authority = (LanceBlobStageAuthority) java.lang.reflect.Proxy.newProxyInstance(
                LanceBlobStageAuthority.class.getClassLoader(), new Class<?>[]{LanceBlobStageAuthority.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "reopenExtentBlobStage" -> Optional.ofNullable(issued.get());
                    case "originalExtentBlobInputRequest" -> new LanceBlobStageAuthority.ExtentInput(original, origin);
                    case "issueExtentBlobStage" -> {
                        assertThat(arguments[2]).isEqualTo(endpoint.toString());
                        assertThat((byte[]) arguments[3]).isEqualTo(original.sha256());
                        var invocation = new SourcePrepareInvocation(reservation.executionId(),
                                reservation.fingerprint(), "34".repeat(16), 0, "", endpoint.toString(),
                                original.sha256());
                        var grant = new StageGrant(invocation, GRANT, true);
                        assertThat(issued.compareAndSet(null, grant)).isTrue();
                        yield grant;
                    }
                    case "reopenExtentBlobInventory" -> Optional.ofNullable(durable.get())
                            .map(value -> LanceBlobExtentStageSeal.storedView(value.toByteArray()));
                    case "observeExtentBlobInitial" -> {
                        var observed = LanceBlobExtentStageSeal.initial(reservation, GRANT, origin,
                                (byte[]) arguments[2]);
                        assertThat(durable.compareAndSet(null, observed.inventory())).isTrue();
                        yield observed;
                    }
                    default -> throw new AssertionError("Unexpected original owner call " + method.getName());
                });
        producer.createContext("/v1/native-dataset/control", exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                assertThat(command.getCommandType()).isEqualTo(
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE);
                var request = command.getPayload().unpack(LanceBlobStageControlRequest.class);
                LanceBlobStageControlCodec.requireRequest(command.getCommandType(), request);
                assertThat(request.getInput()).isEqualTo(wire);
                assertThat(request.getInput().hasAppendBase()).isFalse();
                assertThat(request.hasExtentSuccessorWitness()).isFalse();
                calls.incrementAndGet();
                reply(exchange, LanceBlobStageControlResult.newBuilder()
                        .setState(LanceBlobStageControlResult.State.PRESENT)
                        .setInvocationId(request.getInvocationId()).setRequestSha256(request.getRequestSha256())
                        .setInventory(initial.inventory()).build());
            }
        });
        producer.start();
        try (var client = new NativeDatasetControlClient("fixture-internal-credential")) {
            var dispatcher = new LanceBlobStageDispatcher(authority, client);
            var execution = new LanceBlobStageDispatcher.Execution(catalog(),
                    SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer").build(),
                    ExecutionOwnerIdentity.newBuilder().setOwnerId("owner").setOwnerIncarnation("incarnation")
                            .setFencingToken(1).build(), 1, System.currentTimeMillis() + 30_000);
            assertThat(dispatcher.prepareExtent(reservation, GRANT, execution, bytes -> endpoint, () -> {}))
                    .isPresent();
            assertThat(dispatcher.prepareExtent(reservation, GRANT, execution, bytes -> {
                throw new AssertionError("Already issued original producer must not be selected twice");
            }, () -> {})).isPresent();
            assertThat(calls.get()).isEqualTo(1);
        } finally {
            producer.stop(0);
        }
    }

    private static void exerciseObserver(String mode) throws Exception {
        exerciseObserver(mode, false);
    }

    private static void exerciseObserver(String mode, boolean creation) throws Exception {
        var reservation = creation ? creationReservation() : reservation();
        var parent = reservation.baseSnapshot();
        LanceBlobExtentStageSeal.Origin origin = creation
                ? LanceBlobExtentProfile.genesis(reservation, catalog())
                : new LanceBlobExtentStageSeal.PriorExtent(parent.orElseThrow().membershipId(),
                        ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(parent.orElseThrow())),
                        parent.orElseThrow().version(), reservation.base().rows(), 0,
                        digest("semantic"), 1, 20, ByteString.EMPTY);
        var initial = LanceBlobExtentStageSeal.initial(reservation, GRANT, origin,
                initialWire(creation).toByteArray());
        var verified = new ArrayList<ExactReceipt>();
        for (var member : initial.inventory().getMembersList()) {
            verified.add(receipt(reservation, member, "original-" + verified.size()));
        }
        var terminal = terminal(reservation, initial, verified);
        verified.add(receipt(reservation, terminal.getMembers(3), "pack-original"));
        var producer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var observer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var producerUri = endpoint(producer);
        var observerUri = endpoint(observer);
        var invocation = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                "34".repeat(16), 0, "", producerUri.toString(), digest("original").toByteArray());
        var grant = new StageGrant(invocation, GRANT, false);
        var calls = java.util.Collections.synchronizedList(new ArrayList<RuntimeCommandType>());
        var proof = new AtomicReference<byte[]>();
        var observerGrant = new AtomicReference<ObserverGrant>();
        var observation = new AtomicReference<LanceBlobCandidateCodec.ExtentObservation>();
        var prepared = new AtomicInteger();
        var manifest = verified.get(0);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", reservation.base().tableId(), reservation.base().generation(),
                reservation.base().datasetUri(), terminal.getVersion(),
                terminal.getMembers(0).getRelativePath(), HexFormat.of().parseHex(manifest.sha256()),
                reservation.base().schemaSha256(), manifest.revision().sizeBytes(), "V2", reservation.fingerprint(),
                3, SCOPE);
        var candidate = new PreparedSourcePublication(snapshot, terminal.getRows(), terminal.getMembersCount(),
                digest("fixture prepared receipts").toByteArray(), parent.map(AcceptedSourceSnapshot::membershipId).orElse(""));
        var authority = (LanceBlobStageAuthority) java.lang.reflect.Proxy.newProxyInstance(
                LanceBlobStageAuthority.class.getClassLoader(), new Class<?>[]{LanceBlobStageAuthority.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "reopenExtentBlobStage" -> Optional.of(grant);
                    case "reopenExtentBlobInventory" -> Optional.of(
                            LanceBlobExtentStageSeal.storedView(terminal.toByteArray()));
                    case "reopenBlobMember" -> {
                        int ordinal = (Integer) arguments[1];
                        yield new Progress(ordinal, CatalogWriteObjectState.VERIFIED,
                                Optional.of(verified.get(ordinal).revision()));
                    }
                    case "reopenExtentBlobRetirement" -> Optional.ofNullable(proof.get());
                    case "retireExtentBlobStage" -> {
                        assertThat(arguments[1]).isEqualTo(invocation);
                        var raw = (byte[]) arguments[2];
                        LanceBlobStageRetirement.verify(invocation, raw);
                        assertThat(proof.compareAndSet(null, raw)).isTrue();
                        yield raw;
                    }
                    case "reopenExtentBlobCandidateObserver" -> Optional.ofNullable(observerGrant.get());
                    case "reopenExtentBlobCandidate" -> Optional.ofNullable(observation.get());
                    case "originalExtentCandidateSelection" -> creation
                            ? LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(), terminal,
                                    ((LanceBlobExtentStageSeal.Genesis) origin).reservation(),
                                    65536, proof.get(), verified)
                            : LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(), terminal,
                                    legacyParent(reservation), 65536, proof.get(), verified);
                    case "issueExtentBlobCandidateObserver" -> {
                        assertThat(proof.get()).isNotNull();
                        assertThat(arguments[2]).isEqualTo(observerUri.toString());
                        var call = (LanceBlobCandidateCodec.OriginalObserverCall) arguments[1];
                        var issued = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                                "56".repeat(16), 0, "", observerUri.toString(), call.sha256());
                        var value = new ObserverGrant(issued, true);
                        assertThat(observerGrant.compareAndSet(null, value)).isTrue();
                        yield value;
                    }
                    case "observeExtentBlobCandidate" -> {
                        var issued = observerGrant.get().invocation();
                        var call = (LanceBlobCandidateCodec.OriginalObserverCall) arguments[2];
                        assertThat(arguments[1]).isEqualTo(issued);
                        var observed = LanceBlobCandidateObserveResult.parseFrom((byte[]) arguments[3]);
                        var result = LanceBlobCandidateCodec.extentObserverResult(call.issue(issued), observed);
                        assertThat(observation.compareAndSet(null, result)).isTrue();
                        yield result;
                    }
                    case "prepareExtentBlobPublication" -> {
                        assertThat(observation.get()).isNotNull();
                        prepared.incrementAndGet();
                        yield candidate;
                    }
                    default -> throw new AssertionError("Unexpected original owner call " + method.getName());
                });
        producer.createContext("/v1/native-dataset/control", exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                var type = command.getCommandType();
                calls.add(type);
                var request = command.getPayload().unpack(LanceBlobStageControlRequest.class);
                LanceBlobStageControlCodec.requireRequest(type, request);
                assertThat(request.getClosureProfileValue()).isEqualTo(2);
                var result = LanceBlobStageControlResult.newBuilder().setInvocationId(request.getInvocationId())
                        .setRequestSha256(request.getRequestSha256());
                if (type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE) {
                    assertThat(proof.get()).isNull();
                    result.setState(LanceBlobStageControlResult.State.RETIRED);
                } else {
                    assertThat(type).isEqualTo(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT);
                    assertThat(request.getRetirementResponseSha256())
                            .isEqualTo(ProtocolChecksums.sha256(proof.get()).getDigest());
                    result.setState(LanceBlobStageControlResult.State.ACKNOWLEDGED);
                }
                reply(exchange, result.build());
            }
        });
        observer.createContext("/v1/native-dataset/control", exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                calls.add(command.getCommandType());
                assertThat(command.getCommandType()).isEqualTo(
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE);
                var request = command.getPayload().unpack(LanceBlobCandidateObserveRequest.class);
                LanceBlobCandidateCodec.requireRequest(request);
                assertThat(request.getSelection().hasCreateReservation()).isEqualTo(creation);
                assertThat(request.getSelection().hasAppendBase()).isEqualTo(!creation);
                assertThat(request.getOriginalObserver().getInvocationId())
                        .isEqualTo(observerGrant.get().invocation().invocationId());
                assertThat(request.getSelection().getRetirementResponseSha256())
                        .isEqualTo(ProtocolChecksums.sha256(proof.get()).getDigest());
                if (mode.equals("lost")) return;
                var root = terminal.getProducerExtentRoot();
                if (mode.equals("wrong")) root = root.toBuilder().setRowRootSha256(digest("wrong root")).build();
                var result = LanceBlobCandidateObserveResult.newBuilder().setSdkJoined(true).setClosureProfileValue(2)
                        .setOriginalObserver(request.getOriginalObserver())
                        .setSelectionSha256(ProtocolChecksums.sha256(request.getSelection().toByteArray()).getDigest())
                        .setInventorySha256(terminal.getInventorySha256())
                        .setPhysicalSchemaSha256(terminal.getPhysicalSchemaSha256())
                        .setSemanticSchemaSha256(terminal.getSemanticSchemaSha256()).setRows(terminal.getRows())
                        .addFieldRows(LanceBlobCandidateObserveResult.FieldRows.newBuilder().setFieldId(0)
                                .setExtentRoot(root)).build();
                reply(exchange, result);
            }
        });
        producer.start();
        observer.start();
        try (var client = new NativeDatasetControlClient("fixture-internal-credential")) {
            var dispatcher = new LanceBlobStageDispatcher(authority, client);
            var execution = new LanceBlobStageDispatcher.Execution(catalog(),
                    SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer").build(),
                    ExecutionOwnerIdentity.newBuilder().setOwnerId("owner").setOwnerIncarnation("incarnation")
                            .setFencingToken(1).build(), 1, System.currentTimeMillis() + 30_000);
            assertThat(dispatcher.retireExtent(reservation, execution, () -> {})).isPresent();
            var target = new LanceBlobStageDispatcher.ObserverTarget(observerUri, WorkerExecutionIdentity.newBuilder()
                    .setAdmissionDomainId("00000000-0000-0000-0000-000000000005")
                    .setIncarnationId("00000000-0000-0000-0000-000000000006").build());
            java.util.function.Supplier<Optional<PreparedSourcePublication>> complete =
                    () -> dispatcher.completeExtentPublication(reservation, GRANT, execution,
                            ignored -> { throw new AssertionError("Retired stage must never prepare again"); },
                            endpoint -> {
                                assertThat(endpoint).isEqualTo(producerUri);
                                return target;
                            }, () -> {});
            if (mode.equals("wrong")) {
                assertThatThrownBy(complete::get).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("Independent extent observation");
            } else if (mode.equals("lost")) {
                assertThat(complete.get()).isEmpty();
            } else {
                assertThat(complete.get()).containsSame(candidate);
            }
            assertThat(calls.stream().filter(type -> type
                    == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE).count()).isEqualTo(1);
            assertThat(prepared.get()).isEqualTo(mode.equals("positive") ? 1 : 0);
            if (mode.equals("positive")) {
                assertThat(complete.get()).containsSame(candidate);
            } else {
                assertThat(complete.get()).isEmpty();
                assertThat(prepared.get()).isZero();
            }
            assertThat(calls.stream().filter(type -> type
                    == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE).count()).isEqualTo(1);
            assertThat(calls.stream().filter(type -> type
                    == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE).count()).isEqualTo(1);
        } finally {
            producer.stop(0);
            observer.stop(0);
        }
    }

    private static void reply(com.sun.net.httpserver.HttpExchange exchange, com.google.protobuf.Message message)
            throws java.io.IOException {
        var raw = RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(message)).build().toByteArray();
        exchange.sendResponseHeaders(200, raw.length);
        exchange.getResponseBody().write(raw);
    }

    private static void exercise(boolean unknownPack) throws Exception {
        var reservation = reservation();
        var parent = reservation.baseSnapshot().orElseThrow();
        var prior = new LanceBlobExtentStageSeal.PriorExtent(parent.membershipId(),
                ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(parent)), parent.version(),
                reservation.base().rows(), 0, digest("semantic"), 1, 20, ByteString.EMPTY);
        var initial = LanceBlobExtentStageSeal.initial(reservation, GRANT, prior, initialWire().toByteArray());
        var verified = new ArrayList<ExactReceipt>();
        for (var member : initial.inventory().getMembersList()) {
            verified.add(receipt(reservation, member, "original-" + verified.size()));
        }
        var terminal = terminal(reservation, initial, verified);
        var producer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var verifier = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        URI producerUri = endpoint(producer);
        URI verifierUri = endpoint(verifier);
        var invocation = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                "34".repeat(16), 0, "", producerUri.toString(), digest("original").toByteArray());
        var grant = new StageGrant(invocation, GRANT, false);
        var calls = java.util.Collections.synchronizedList(new ArrayList<RuntimeCommandType>());
        var durable = new AtomicReference<LanceBlobStageInventory>(unknownPack ? terminal : initial.inventory());
        var state = new AtomicReference<>(new Progress(3, unknownPack ? CatalogWriteObjectState.STARTED
                : CatalogWriteObjectState.RESERVED, Optional.empty()));
        var actualPack = receipt(reservation, terminal.getMembers(3), "pack-original");
        var authority = (LanceBlobStageAuthority) java.lang.reflect.Proxy.newProxyInstance(
                LanceBlobStageAuthority.class.getClassLoader(), new Class<?>[]{LanceBlobStageAuthority.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "reopenExtentBlobStage" -> Optional.of(grant);
                    case "reopenExtentBlobInventory" -> Optional.of(
                            LanceBlobExtentStageSeal.storedView(durable.get().toByteArray()));
                    case "reopenBlobMember" -> memberProgress((Integer) arguments[1], verified, state.get());
                    case "verifiedExtentBlobPrefix" -> new ExtentPrefix(initial, verified,
                            durable.get().hasProducerExtentRoot()
                                    ? Optional.of(LanceBlobExtentStageSeal.storedView(durable.get().toByteArray()))
                                    : Optional.empty());
                    case "finalizeExtentBlobStage" -> {
                        var raw = (byte[]) arguments[2];
                        var finalValue = LanceBlobExtentStageSeal.finalInventory(reservation, GRANT, initial,
                                prior, verified, raw);
                        assertThat(durable.compareAndSet(initial.inventory(), finalValue)).isTrue();
                        yield LanceBlobExtentStageSeal.storedView(finalValue.toByteArray());
                    }
                    case "startBlobMember" -> {
                        assertThat(arguments[1]).isEqualTo(3);
                        assertThat(durable.get()).isEqualTo(terminal);
                        assertThat(state.get().state()).isEqualTo(CatalogWriteObjectState.RESERVED);
                        state.set(new Progress(3, CatalogWriteObjectState.STARTED, Optional.empty()));
                        yield null;
                    }
                    case "acknowledgeBlobMember" -> {
                        assertThat(arguments[2]).isEqualTo(actualPack.revision());
                        state.set(new Progress(3, CatalogWriteObjectState.ACKNOWLEDGED,
                                Optional.of(actualPack.revision())));
                        yield null;
                    }
                    case "confirmBlobMember" -> {
                        assertThat(arguments[2]).isEqualTo(actualPack.revision());
                        assertThat(arguments[3]).isEqualTo(actualPack.sha256());
                        state.set(new Progress(3, CatalogWriteObjectState.VERIFIED,
                                Optional.of(actualPack.revision())));
                        yield new Member(3, actualPack);
                    }
                    default -> throw new AssertionError("Unexpected original owner call " + method.getName());
                });
        var route = (com.sun.net.httpserver.HttpHandler) exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                var type = command.getCommandType();
                calls.add(type);
                var response = RuntimeCommandResponse.newBuilder().setSuccess(true);
                if (LanceBlobStageControlCodec.isExtentFinalization(type)) {
                    assertThat(exchange.getLocalAddress().getPort()).isEqualTo(producer.getAddress().getPort());
                    var request = command.getPayload().unpack(LanceBlobStageControlRequest.class);
                    LanceBlobStageControlCodec.requireRequest(type, request);
                    assertThat(request.getExtentFinalize()).isEqualTo(
                            LanceBlobExtentStageSeal.request(reservation, initial, verified));
                    var result = LanceBlobStageControlResult.newBuilder().setInvocationId(request.getInvocationId())
                            .setRequestSha256(request.getRequestSha256());
                    if (type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT) {
                        result.setState(LanceBlobStageControlResult.State.ABSENT);
                    } else {
                        result.setState(LanceBlobStageControlResult.State.PRESENT).setInventory(terminal);
                    }
                    response.setPayload(Any.pack(result.build()));
                } else {
                    var request = command.getPayload().unpack(LanceBlobStageMemberRequest.class);
                    LanceBlobStageMemberCodec.requireRequest(type, request);
                    assertThat(request.getOrdinal()).isEqualTo(3);
                    assertThat(request.getInventorySha256()).isEqualTo(terminal.getInventorySha256());
                    assertThat(request.getStage().getClosureProfileValue()).isEqualTo(2);
                    boolean verify = type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY;
                    assertThat(exchange.getLocalAddress().getPort())
                            .isEqualTo((verify ? verifier : producer).getAddress().getPort());
                    var result = LanceBlobStageMemberResult.newBuilder()
                            .setInvocationId(request.getStage().getInvocationId())
                            .setRequestSha256(request.getStage().getRequestSha256()).setOrdinal(3);
                    if (unknownPack) {
                        assertThat(type).isEqualTo(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE);
                        result.setState(LanceBlobStageMemberResult.State.ABSENT);
                    } else {
                        assertThat(state.get().state()).isEqualTo(verify ? CatalogWriteObjectState.ACKNOWLEDGED
                                : CatalogWriteObjectState.STARTED);
                        result.setState(verify ? LanceBlobStageMemberResult.State.VERIFIED
                                : LanceBlobStageMemberResult.State.ACKNOWLEDGED)
                                .setRevision(ObjectRevisionCodec.encode(actualPack.revision()))
                                .setSha256(terminal.getMembers(3).getSha256());
                    }
                    response.setPayload(Any.pack(result.build()));
                }
                byte[] raw = response.build().toByteArray();
                exchange.sendResponseHeaders(200, raw.length);
                exchange.getResponseBody().write(raw);
            }
        };
        producer.createContext("/v1/native-dataset/control", route);
        verifier.createContext("/v1/native-dataset/control", route);
        producer.start();
        verifier.start();
        try (var client = new NativeDatasetControlClient("fixture-internal-credential")) {
            var dispatcher = new LanceBlobStageDispatcher(authority, client);
            var execution = new LanceBlobStageDispatcher.Execution(
                    CatalogExecutionBinding.newBuilder().setCatalogName("lake").build(),
                    SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer").build(),
                    ExecutionOwnerIdentity.newBuilder().setOwnerId("owner").setOwnerIncarnation("incarnation")
                            .setFencingToken(1).build(), 1, System.currentTimeMillis() + 30_000);
            var result = dispatcher.transferExtentMembers(reservation, execution, original -> {
                assertThat(original).isEqualTo(producerUri);
                return verifierUri;
            }, () -> {});
            if (unknownPack) {
                assertThat(result).isEmpty();
                assertThat(state.get().state()).isEqualTo(CatalogWriteObjectState.STARTED);
                assertThat(calls).containsExactly(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE);
            } else {
                assertThat(result).contains(terminal);
                assertThat(calls).containsExactly(
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT,
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT,
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT,
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY);
                assertThat(dispatcher.transferExtentMembers(reservation, execution, uri -> {
                    throw new AssertionError("Verified terminal must not dispatch again");
                }, () -> {})).contains(terminal);
                assertThat(calls).hasSize(4);
            }
        } finally {
            producer.stop(0);
            verifier.stop(0);
        }
    }

    private static Progress memberProgress(int ordinal, List<ExactReceipt> verified, Progress pack) {
        if (ordinal == 3) return pack;
        return new Progress(ordinal, CatalogWriteObjectState.VERIFIED, Optional.of(verified.get(ordinal).revision()));
    }

    private static URI endpoint(HttpServer server) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1/native-dataset/control");
    }

    @Test
    void signedOriginalProducerCannotBeReplacedAtItsExistingEndpoint() {
        var reservation = reservation();
        var original = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active(
                "producer", "original.example.test", 8080, 9090);
        var replacement = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active(
                "producer", "original.example.test", 8080, 9090,
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("replacement"));
        var second = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active(
                "observer", "observer.example.test", 8081, 9091);
        long timestamp = 123L;
        var transaction = LanceBlobExtentQualification.transaction(reservation, timestamp,
                original.workerExecutionIdentity());
        var expected = new LanceBlobStageEvidence.Expected(transaction, timestamp, 65536, 2097152);
        var invocation = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                "a".repeat(32), 0, "", "http://original.example.test:8080/v1/native-dataset/control",
                digest("input").toByteArray());
        var grant = new StageGrant(invocation, expected, false);
        assertThat(WorkerNativeDatasetControl.originalExtentProducer(reservation, grant, List.of(original, second)))
                .isSameAs(original);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.originalExtentProducer(
                reservation, grant, List.of(replacement, second)))
                .isInstanceOf(org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException.class);
        assertThat(LanceBlobExtentQualification.transaction(reservation, timestamp, replacement.workerExecutionIdentity()))
                .isNotEqualTo(transaction);
        var moved = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active(
                "producer", "new.example.test", 8082, 9092, original.workerExecutionIdentity());
        assertThat(WorkerNativeDatasetControl.originalExtentObserver(reservation, expected, List.of(moved, second),
                java.net.URI.create(invocation.workerEndpoint()))).isSameAs(second);

    }

    private static SourcePublicationReservation reservation() {
        String root = "s3://bucket/db/t";
        var parent = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 9, root, 1, "_pangrova/prepared/" + OLD + ".manifest",
                digest("manifest").toByteArray(), digest("schema").toByteArray(), 64, "V2", OLD, 3, SCOPE);
        var state = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")),
                "table", root, 9, 3, 1, 3, digest("schema").toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(state, "execution", NEXT, "_pangrova/prepared/" + NEXT + ".manifest",
                Optional.of(parent), SCOPE, SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private static SourcePublicationReservation creationReservation() {
        var state = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")),
                "table", "s3://bucket/db/t", 9, 1, 0, 0, digest("schema").toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(state, "execution", NEXT, "_pangrova/prepared/" + NEXT + ".manifest",
                Optional.empty(), SCOPE, SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private static LanceBlobStageInventory initialWire() {
        return initialWire(false);
    }

    private static LanceBlobStageInventory initialWire(boolean creation) {
        var wire = LanceBlobStageInventory.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(NEXT))
                .setTransactionUuid(ByteString.fromHex("102030405060708090a0b0c0d0e0f001"))
                .setTimestampNanos(GRANT.timestampNanos()).setVersion(creation ? 1 : 2).setRows(creation ? 1 : 4).addBlobFieldIds(0)
                .setPhysicalSchemaSha256(digest("schema")).setSemanticSchemaSha256(digest("semantic"))
                .setProducerExtentRowRootSha256(digest("new rows")).setTotalBytes(20)
                .addMembers(member(LanceBlobStageInventory.Member.Role.MANIFEST,
                        "_pangrova/prepared/" + NEXT + ".manifest", 4))
                .addMembers(member(LanceBlobStageInventory.Member.Role.TRANSACTION, "_transactions/" + (creation ? 0 : 1) + "-" + TX + ".txn", 6))
                .addMembers(member(LanceBlobStageInventory.Member.Role.DATA, "data/part.lance", 10));
        return wire.setInventorySha256(memberDigest(wire.getMembersList(), false)).build();
    }

    private static LanceBlobStageInventory terminal(SourcePublicationReservation reservation,
            LanceBlobExtentStageSeal.Initial initial, List<ExactReceipt> verified) {
        boolean creation = reservation.baseSnapshot().isEmpty();
        var scope = creation ? LanceBlobExtentProfile.genesis(reservation, catalog()).stableScope()
                : ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(reservation.baseSnapshot().orElseThrow()));
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1)
                .setVersion(initial.inventory().getVersion()).setRows(initial.inventory().getRows())
                .setSourceScopeSha256(scope).setPublicationIntentSha256(ByteString.fromHex(NEXT))
                .setBlobFieldId(0).setDataObjects(creation ? 1 : 2).setDataBytes(creation ? 10 : 30).setRowRootSha256(digest("new rows"))
                .setMemberRootSha256(digest("members")).setPackIndexSha256(digest("index"))
                .setPackIndexBytes(530).setPackBytes(4096).setPackSha256(digest("pack")).build();
        var wire = initial.inventory().toBuilder()
                .addMembers(LanceBlobStageInventory.Member.newBuilder().setRole(LanceBlobStageInventory.Member.Role.EXTENT_PACK)
                        .setRelativePath("_pangrova/blob-extents/" + NEXT + "/" + Sha256Digests.sha256Hex("pack") + ".bin")
                        .setSizeBytes(root.getPackBytes()).setSha256(root.getPackSha256()))
                .setProducerExtentRoot(root).setOriginalInitialInventorySha256(initial.rawSha256())
                .setVerifiedPrefixReceiptsSha256(LanceBlobExtentStageSeal.receiptDigest(
                        LanceBlobExtentStageSeal.request(reservation, initial, verified)))
                .setTotalBytes(initial.inventory().getTotalBytes() + root.getPackBytes());
        return wire.setInventorySha256(memberDigest(wire.getMembersList(), true)).build();
    }

    private static LanceBlobStageInventory.Member member(LanceBlobStageInventory.Member.Role role, String path, long size) {
        return LanceBlobStageInventory.Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(size)
                .setSha256(digest(path)).build();
    }

    private static ExactReceipt receipt(SourcePublicationReservation reservation, LanceBlobStageInventory.Member member,
            String version) {
        String path = member.getRelativePath();
        return new ExactReceipt(reservation.base().datasetUri() + "/" + path,
                new ExactObjectRevision(StorageType.S3, SCOPE, "db/t/" + path, version, member.getSizeBytes()),
                HexFormat.of().formatHex(member.getSha256().toByteArray()));
    }

    private static ByteString memberDigest(List<LanceBlobStageInventory.Member> members, boolean terminal) {
        var digest = Sha256Digests.sha256();
        digest.update((terminal ? "pangrova.lance.managed-blob.members.v2\0"
                : "pangrova.lance.managed-blob.members.v1\0").getBytes(StandardCharsets.UTF_8));
        digest.update(ByteBuffer.allocate(4).putInt(members.size()).array());
        for (var member : members) {
            var path = member.getRelativePathBytes();
            digest.update(ByteBuffer.allocate(8).putInt(member.getRoleValue()).putInt(path.size()).array());
            digest.update(path.asReadOnlyByteBuffer());
            digest.update(ByteBuffer.allocate(8).putLong(member.getSizeBytes()).array());
            digest.update(member.getSha256().asReadOnlyByteBuffer());
        }
        return ByteString.copyFrom(digest.digest());
    }

    private static ByteString digest(String text) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(text));
    }
}
