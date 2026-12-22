package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeRowDeletionObservationCodec;
import org.pangrova.protocol.catalog.NativeSchemaMutationObservationCodec;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.SourceRowDeletionAuthority;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.LanceRenameField;
import org.pangrova.protocol.v2.LanceObservedMutationManifest;
import org.pangrova.protocol.v2.LanceObservedMutationMember;
import org.pangrova.protocol.v2.LanceObservedSchemaField;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.ObserveRowDeletionRequest;
import org.pangrova.protocol.v2.ObserveRowDeletionResult;
import org.pangrova.protocol.v2.ObserveSchemaMutationRequest;
import org.pangrova.protocol.v2.ObserveSchemaMutationResult;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;
import org.pangrova.protocol.v2.SchemaEvolutionOperation;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/** Real independent loopback RPC and the actual shared writer; SDK/provider/catalog facts are recording fixtures. */
class RowMutationDispatcherTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final ByteString MANIFEST = ByteString.copyFromUtf8("candidate manifest");
    private static final ByteString TRANSACTION = ByteString.copyFromUtf8("candidate transaction");
    private static final String ORIGINAL = Sha256Digests.sha256Hex("original");
    private static final String CANDIDATE = Sha256Digests.sha256Hex("candidate");
    private static final byte[] SCHEMA = HexFormat.of().parseHex("ab".repeat(32));

    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
            .setConnectorProvider("lance").setCatalogIncarnationId("instance").setCatalogRevision(1)
            .setConfigurationFingerprint(ProtocolChecksums.sha256(ByteString.copyFromUtf8("catalog"))).build();
    private static final ExecutionOwnerIdentity OWNER = ExecutionOwnerIdentity.newBuilder()
            .setOwnerId("coordinator").setOwnerIncarnation("process").setFencingToken(1).build();

    @Test
    void completeAndReopenUsesOneOriginalProducerAndTwoVerifiedOutputsBeforeIndependentObservation()
            throws Exception {
        var fixture = new Fixture();
        var calls = java.util.Collections.synchronizedList(new ArrayList<RuntimeCommandType>());
        var producer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var observer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        producer.createContext("/v1/native-dataset/control", exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                assertThat(command.getCommandType()).isEqualTo(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE);
                calls.add(command.getCommandType());
                var request = command.getPayload().unpack(PrepareRowDeleteRequest.class);
                NativeDatasetMutationCodec.requireRequest(request);
                send(exchange, fixture.result(request));
            }
        });
        observer.createContext("/v1/native-dataset/control", exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                assertThat(command.getCommandType()).isEqualTo(
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION);
                calls.add(command.getCommandType());
                var request = command.getPayload().unpack(ObserveRowDeletionRequest.class);
                NativeRowDeletionObservationCodec.requireRequest(request);
                assertThat(fixture.outputs.values()).hasSize(2).allMatch(
                        recorded -> recorded.state() == CatalogWriteObjectState.VERIFIED);
                send(exchange, fixture.observed(request));
            }
        });
        producer.start();
        observer.start();
        try (var client = new NativeDatasetControlClient("fixture-credential")) {
            URI original = endpoint(producer);
            URI independent = endpoint(observer);
            var registry = new InMemoryWorkerRegistry();
            var registration = new WorkerManager(registry);
            registration.registerWorker(TestWorkerInfoBuilder.withLoad("original-producer", "127.0.0.1",
                    original.getPort(), original.getPort(), 0));
            registration.registerWorker(TestWorkerInfoBuilder.withLoad("independent-observer", "127.0.0.1",
                    independent.getPort(), independent.getPort(), 2));
            // Reopen the actual registered identities, rather than supplying a test-only observer endpoint.
            var registered = new WorkerManager(registry);
            registered.loadFromRegistry();
            assertThat(registered.getActiveWorkers()).hasSize(2);
            assertThat(registered.getWorker("original-producer").workerExecutionIdentity())
                    .isNotEqualTo(registered.getWorker("independent-observer").workerExecutionIdentity());
            var issued = fixture.issue(original);
            var dispatcher = new RowMutationDispatcher(fixture.authority, fixture.sources, client);
            var lease = new SourceMutationLease(OWNER, 1, issued.request().getDeadlineEpochMs(), () -> {});
            var first = dispatcher.complete(fixture.intent, issued, fixture.storage, fixture.location,
                    () -> lease, recorded -> {
                        assertThat(recorded).isEqualTo(original);
                        var selected = WorkerNativeDatasetControl.selectIndependentObserver(
                                registered.getActiveWorkers(), recorded);
                        assertThat(selected).isEqualTo(independent);
                        return selected;
                    });
            assertThat(first.table().rows()).isOne();
            assertThat(fixture.writes).containsExactly(SourceMutationOutputKind.TRANSACTION,
                    SourceMutationOutputKind.MANIFEST);
            assertThat(fixture.reads).isEqualTo(2);
            var recovered = fixture.authority.reopenRowDeletion(fixture.intent).orElseThrow();
            var second = dispatcher.complete(fixture.intent, recovered, fixture.storage, fixture.location,
                    () -> lease, recorded -> WorkerNativeDatasetControl.selectIndependentObserver(
                            registered.getActiveWorkers(), recorded));
            assertThat(second.reference().membershipId()).isEqualTo(first.reference().membershipId());
            assertThat(fixture.writes).hasSize(2);
            assertThat(fixture.reads).isEqualTo(4);
            assertThat(fixture.adoptions).isEqualTo(2);
            assertThat(calls).containsExactly(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION);
        } finally {
            producer.stop(0);
            observer.stop(0);
        }
    }

    @Test
    void schemaRenameUsesOriginalProducerAndIndependentObservationBeforeAdoptionAndRecovery() throws Exception {
        var fixture = new Fixture();
        var calls = java.util.Collections.synchronizedList(new ArrayList<RuntimeCommandType>());
        var producer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var observer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        producer.createContext("/v1/native-dataset/control", exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                assertThat(command.getCommandType()).isEqualTo(
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_SCHEMA_EVOLUTION);
                calls.add(command.getCommandType());
                var request = command.getPayload().unpack(PrepareSchemaEvolutionRequest.class);
                NativeDatasetMutationCodec.requireRequest(request);
                send(exchange, fixture.schemaResult(request));
            }
        });
        observer.createContext("/v1/native-dataset/control", exchange -> {
            try (exchange) {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                assertThat(command.getCommandType()).isEqualTo(
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION);
                calls.add(command.getCommandType());
                var request = command.getPayload().unpack(ObserveSchemaMutationRequest.class);
                NativeSchemaMutationObservationCodec.requireRequest(request);
                assertThat(fixture.outputs.values()).hasSize(2).allMatch(
                        recorded -> recorded.state() == CatalogWriteObjectState.VERIFIED);
                send(exchange, fixture.schemaObserved(request));
            }
        });
        producer.start();
        observer.start();
        try (var client = new NativeDatasetControlClient("fixture-credential")) {
            URI original = endpoint(producer);
            URI independent = endpoint(observer);
            var issued = fixture.issueSchema(original);
            var dispatcher = new SchemaMutationDispatcher(fixture.schemaAuthority, fixture.sources, client);
            var checkpoints = new java.util.concurrent.atomic.AtomicInteger();
            var lease = new SourceMutationLease(OWNER, 1, issued.request().getDeadlineEpochMs(),
                    checkpoints::incrementAndGet);
            var result = dispatcher.complete(fixture.schemaIntent, issued, fixture.storage, fixture.location,
                    () -> lease, recorded -> {
                        assertThat(recorded).isEqualTo(original);
                        return independent;
                    });
            assertThat(result.table().rows()).isEqualTo(fixture.schemaIntent.base().table().rows());
            assertThat(result.table().schemaSha256()).isEqualTo(fixture.schemaIntent.target().schemaSha256());
            assertThat(fixture.writes).containsExactly(SourceMutationOutputKind.TRANSACTION,
                    SourceMutationOutputKind.MANIFEST);
            assertThat(fixture.reads).isEqualTo(2);
            assertThat(checkpoints.get()).isGreaterThan(3);

            var recovered = fixture.schemaAuthority.reopenSchemaMutation(fixture.schemaIntent).orElseThrow();
            var successor = new SourceMutationLease(OWNER.toBuilder().setOwnerIncarnation("successor")
                    .setFencingToken(2).build(), 2, issued.request().getDeadlineEpochMs(), checkpoints::incrementAndGet);
            var second = dispatcher.complete(fixture.schemaIntent, recovered, fixture.storage, fixture.location,
                    () -> successor, recorded -> {
                        assertThat(recorded).isEqualTo(original);
                        return independent;
                    });
            assertThat(second.reference().membershipId()).isEqualTo(result.reference().membershipId());
            assertThat(second.table().schemaSha256()).isEqualTo(result.table().schemaSha256());
            assertThat(fixture.writes).hasSize(2);
            assertThat(fixture.reads).isEqualTo(4);
            assertThat(fixture.adoptions).isEqualTo(2);
            assertThat(calls).containsExactly(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_SCHEMA_EVOLUTION,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION,
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION);
        } finally {
            producer.stop(0);
            observer.stop(0);
        }
    }

    private static URI endpoint(HttpServer server) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1/native-dataset/control");
    }

    private static void send(com.sun.net.httpserver.HttpExchange exchange, com.google.protobuf.Message message)
            throws java.io.IOException {
        byte[] response = RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(message))
                .build().toByteArray();
        exchange.sendResponseHeaders(200, response.length);
        exchange.getResponseBody().write(response);
    }

    private static final class Fixture {
        final ObjectLocation location = new ObjectLocation(new StorageProfile("fixture", StorageType.S3,
                "bucket", "warehouse/table.lance", "https://fixture.invalid", "us-east-1", Map.of(), Map.of()),
                "warehouse/table.lance");
        final Map<SourceMutationOutputKind, SourceMutationOutput.Recorded> outputs =
                new EnumMap<>(SourceMutationOutputKind.class);
        final Map<ExactObjectRevision, byte[]> payloads = new HashMap<>();
        final List<SourceMutationOutputKind> writes = new ArrayList<>();
        int reads;
        int adoptions;
        final SourceRowDeletionIntent intent;
        final AcceptedSourceClosure closure;
        final ExactReceipt data;
        final SourceExactClosureAuthority sources;
        final SourceRowDeletionAuthority authority;
        final SourceSchemaMutationAuthority schemaAuthority;
        final ObjectStoreAccessor storage;
        SourceRowDeletionAuthority.Issued original;
        SourceSchemaMutationAuthority.Issued schemaOriginal;
        SourceSchemaEvolutionIntent schemaIntent;

        Fixture() {
            var deployment = new SourceCatalogDeployment("lake", "instance", 1);
            var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
            String path = "_pangrova/prepared/" + ORIGINAL + ".manifest";
            var manifest = receipt(path, "old-manifest", ByteString.copyFromUtf8("old manifest"));
            data = receipt("data/part.lance", "original-member", ByteString.copyFromUtf8("data fixture"));
            var base = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1, ROOT, 1, path,
                    HexFormat.of().parseHex(manifest.sha256()), SCHEMA, manifest.revision().sizeBytes(), "V2",
                    ORIGINAL, 1, location.revisionScopeSha256());
            var table = new SourceTableState(key, "table", ROOT, 1, 2, 1, 2, SCHEMA, new byte[]{1});
            var target = new SourceTableState(key, "table", ROOT, 1, 3, 2, 1, SCHEMA, new byte[]{2});
            intent = new SourceRowDeletionIntent("execution", new SourceSnapshot(table, base), target, List.of(15L));
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            String digest = CatalogObjectMembership.verifyExact(scope,
                    List.of(new CatalogObjectMembership.Required(data.uri(), data.revision().sizeBytes())).iterator(),
                    List.of(data).iterator()).digest(scope);
            closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(base), manifest, 1, digest);
            sources = (SourceExactClosureAuthority) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{SourceExactClosureAuthority.class},
                    (proxy, method, args) -> applyAuthority(method.getName(), args));
            authority = (SourceRowDeletionAuthority) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{SourceRowDeletionAuthority.class},
                    (proxy, method, args) -> applyAuthority(method.getName(), args));
            schemaAuthority = (SourceSchemaMutationAuthority) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{SourceSchemaMutationAuthority.class},
                    (proxy, method, args) -> applyAuthority(method.getName(), args));
            storage = (ObjectStoreAccessor) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{ObjectStoreAccessor.class},
                    (proxy, method, args) -> applyStorage(method.getName(), args));
        }

        private ExactReceipt receipt(String path, String version, ByteString bytes) {
            return new ExactReceipt(ROOT + "/" + path, location.exactRevision(path, version, bytes.size()),
                    Sha256Digests.sha256Hex(bytes.toByteArray()));
        }

        SourceRowDeletionAuthority.Issued issue(URI worker) {
            var wire = NativeDatasetMutationCodec.bind(intent.base().reference(), CATALOG, sources,
                    LanceMutationIntent.newBuilder().setPublicationIntentId(CANDIDATE)
                            .setTransactionUuid(UUID.randomUUID().toString()).setTimestampEpochNanos(1234).build());
            var request = PrepareRowDeleteRequest.newBuilder().setCatalog(CATALOG).setSource(wire)
                    .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer"))
                    .setDatasetUri(ROOT).setVersion(1)
                    .setManifestSha256(checksum(closure.manifest().sha256())).setExecutionId(intent.executionId())
                    .setExecutionOwner(OWNER).setControlEpoch(1).setDeadlineEpochMs(System.currentTimeMillis() + 60_000)
                    .addAllStableRowIds(intent.stableRowIds()).build();
            return issue(request, worker.toString());
        }

        SourceRowDeletionAuthority.Issued issue(PrepareRowDeleteRequest request, String worker) {
            assertThat(original).isNull();
            NativeDatasetMutationCodec.requireRequest(request);
            assertThat(request.getStableRowIdsList()).isEqualTo(intent.stableRowIds());
            var reservation = new SourcePublicationReservation(intent.base().table(), intent.executionId(), CANDIDATE,
                    "_pangrova/prepared/" + CANDIDATE + ".manifest", Optional.of(intent.base().reference()),
                    location.revisionScopeSha256(), SourcePublicationReservation.WINNER_CHECKSUM_V3);
            var invocation = new SourcePrepareInvocation(intent.executionId(), reservation.fingerprint(),
                    "1".repeat(32), 0, "", worker, Sha256Digests.sha256().digest(request.toByteArray()));
            original = new SourceRowDeletionAuthority.Issued(reservation, invocation, request, Optional.empty(), true);
            return original;
        }

        SourceSchemaMutationAuthority.Issued issueSchema(URI worker) {
            var row = issue(worker);
            var base = intent.base();
            var table = base.table();
            var target = new SourceTableState(table.key(), table.tableId(), table.datasetUri(), table.generation(),
                    table.revision() + 1, table.version() + 1, table.rows(),
                    Sha256Digests.sha256().digest("renamed schema".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                    new byte[]{2});
            schemaIntent = new SourceSchemaEvolutionIntent(intent.executionId(), base, target,
                    new SourceSchemaEvolutionIntent.RenameColumn(7, "label", "category"));
            var source = row.request();
            var request = PrepareSchemaEvolutionRequest.newBuilder().setCatalog(source.getCatalog())
                    .setSource(source.getSource()).setSecurity(source.getSecurity()).setDatasetUri(ROOT)
                    .setVersion(source.getVersion()).setManifestSha256(source.getManifestSha256())
                    .setExecutionId(source.getExecutionId()).setExecutionOwner(source.getExecutionOwner())
                    .setControlEpoch(source.getControlEpoch()).setDeadlineEpochMs(source.getDeadlineEpochMs())
                    .setOperation(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_RENAME_COLUMN)
                    .addAllColumnNames(List.of("label", "category"))
                    .setRenameField(LanceRenameField.newBuilder().setFieldId(7)
                            .setSourceName("label").setTargetName("category")).build();
            var invocation = new SourcePrepareInvocation(intent.executionId(), row.reservation().fingerprint(),
                    row.invocation().invocationId(), 0, "", worker.toString(),
                    Sha256Digests.sha256().digest(request.toByteArray()));
            schemaOriginal = new SourceSchemaMutationAuthority.Issued(row.reservation(), invocation, request,
                    Optional.empty(), true);
            return schemaOriginal;
        }

        PrepareSchemaEvolutionResult schemaResult(PrepareSchemaEvolutionRequest request) {
            var result = PrepareSchemaEvolutionResult.newBuilder().setNewVersion(2).setSdkJoined(true)
                    .setManifestSha256(request.getManifestSha256()).setTransactionBytes(TRANSACTION)
                    .setCandidate(result(original.request()).getCandidate()).build();
            NativeDatasetMutationCodec.requireCandidate(request, result);
            return result;
        }

        ObserveSchemaMutationResult schemaObserved(ObserveSchemaMutationRequest request) {
            var base = manifest(1, 2, request.getPreparation().getSource().getExactReceipts().getManifest());
            var originalField = base.getFields(0).toBuilder().setFieldId(7).build();
            var candidate = manifest(2, 2, request.getCandidateManifest()).toBuilder()
                    .setSchemaSha256(checksum(HexFormat.of().formatHex(schemaIntent.target().schemaSha256())))
                    .setFields(0, originalField.toBuilder().setName("category")).build();
            return ObserveSchemaMutationResult.newBuilder().setSdkJoined(true)
                    .setJoinedResponseSha256(request.getJoinedResponseSha256())
                    .setBase(base.toBuilder().setFields(0, originalField))
                    .setCandidate(candidate).setTransaction(request.getCandidateTransaction())
                    .setRenameField(request.getPreparation().getRenameField()).build();
        }

        PrepareRowDeleteResult result(PrepareRowDeleteRequest request) {
            var candidate = LanceMutationCandidate.newBuilder().setSourceManifestSha256(request.getManifestSha256())
                    .setCandidateManifestBytes(MANIFEST).setCandidateManifestSha256(ProtocolChecksums.sha256(MANIFEST))
                    .setTransactionSha256(ProtocolChecksums.sha256(TRANSACTION))
                    .setIntent(request.getSource().getIntent()).setTransactionRelativePath(
                            "_transactions/1-" + request.getSource().getIntent().getTransactionUuid() + ".txn");
            return PrepareRowDeleteResult.newBuilder().setNewVersion(2).setSdkJoined(true)
                    .setManifestSha256(request.getManifestSha256()).setTransactionBytes(TRANSACTION)
                    .setCandidate(candidate).build();
        }

        ObserveRowDeletionResult observed(ObserveRowDeletionRequest request) {
            return ObserveRowDeletionResult.newBuilder().setSdkJoined(true)
                    .setJoinedResponseSha256(request.getJoinedResponseSha256())
                    .setBase(manifest(1, 2, request.getPreparation().getSource().getExactReceipts().getManifest()))
                    .setCandidate(manifest(2, 1, request.getCandidateManifest()))
                    .setTransaction(request.getCandidateTransaction()).addAllRemovedStableIds(intent.stableRowIds())
                    .build();
        }

        private LanceObservedMutationManifest manifest(long version, long rows, LanceReadObjectReceipt receipt) {
            return LanceObservedMutationManifest.newBuilder().setVersion(version).setRows(rows).setManifest(receipt)
                    .setSchemaSha256(checksum(HexFormat.of().formatHex(SCHEMA)))
                    .setFieldCodecSha256(checksum(Sha256Digests.sha256Hex("codec")))
                    .addFields(LanceObservedSchemaField.newBuilder().setFieldId(0).setParentFieldId(-1).setName("label")
                            .setSemanticSha256(checksum(Sha256Digests.sha256Hex("string"))))
                    .addMembers(LanceObservedMutationMember.newBuilder().setRelativePath("data/part.lance")
                            .setBytes(data.revision().sizeBytes())).build();
        }

        private Object applyAuthority(String method, Object[] args) {
            if (method.equals("acceptedExactClosure")) return Optional.of(closure);
            if (method.equals("visitAcceptedExactMembers")) {
                @SuppressWarnings("unchecked")
                var visitor = (Consumer<ExactReceipt>) args[1];
                visitor.accept(data);
                return null;
            }
            if (method.equals("issueRowDeletion")) {
                return issue((PrepareRowDeleteRequest) args[1], (String) args[2]);
            }
            if (method.equals("joinRowDeletion")) {
                var result = (PrepareRowDeleteResult) args[2];
                original = new SourceRowDeletionAuthority.Issued(original.reservation(), original.invocation(),
                        original.request(), Optional.of(result), false);
                return original;
            }
            if (method.equals("reopenRowDeletion")) return Optional.ofNullable(original);
            if (method.equals("adoptRowDeletion")) {
                var observed = (NativeRowDeletionObservationCodec.QualifiedObservation) args[2];
                assertThat(observed.proof().retainedMembers()).containsExactly(data);
                assertThat(observed.proof().rows()).isOne();
                adoptions++;
                var base = intent.base().reference();
                var receipt = observed.proof().manifest();
                var reference = new AcceptedSourceSnapshot(base.deployment(), base.tenant(), base.tableId(),
                        base.generation(), ROOT, 2, original.reservation().manifestRelativePath(),
                        HexFormat.of().parseHex(receipt.sha256()), SCHEMA, receipt.revision().sizeBytes(),
                        base.namingScheme(), CANDIDATE, base.acceptedOriginRevision(), base.exactRevisionScopeSha256());
                return new SourceSnapshot(intent.target(), reference);
            }
            if (method.equals("joinSchemaMutation")) {
                schemaOriginal = new SourceSchemaMutationAuthority.Issued(schemaOriginal.reservation(),
                        schemaOriginal.invocation(), schemaOriginal.request(),
                        Optional.of((PrepareSchemaEvolutionResult) args[2]));
                return schemaOriginal;
            }
            if (method.equals("reopenSchemaMutation")) return Optional.ofNullable(schemaOriginal);
            if (method.equals("adoptSchemaMutation")) {
                var proof = (LanceSchemaEvolutionCandidateProof) args[2];
                assertThat(proof.dataMembershipSha256()).isEqualTo(closure.dataMembershipSha256());
                assertThat(proof.dataObjects()).isEqualTo(closure.dataObjects());
                assertThat(proof.intent()).isEqualTo(schemaIntent);
                adoptions++;
                var base = schemaIntent.base().reference();
                var receipt = proof.targetManifest();
                var reference = new AcceptedSourceSnapshot(base.deployment(), base.tenant(), base.tableId(),
                        base.generation(), ROOT, 2, schemaOriginal.reservation().manifestRelativePath(),
                        HexFormat.of().parseHex(receipt.sha256()), schemaIntent.target().schemaSha256(),
                        receipt.revision().sizeBytes(), base.namingScheme(), CANDIDATE, base.acceptedOriginRevision(),
                        base.exactRevisionScopeSha256());
                return new SourceSnapshot(schemaIntent.target(), reference);
            }
            var output = (SourceMutationOutput) args[2];
            var prior = outputs.get(output.kind());
            return switch (method) {
                case "inspectRowOutput", "inspectSchemaOutput" -> Optional.ofNullable(prior);
                case "reserveRowOutput", "reserveSchemaOutput" -> record(output, CatalogWriteObjectState.RESERVED, null);
                case "startRowOutput", "startSchemaOutput" -> record(output, CatalogWriteObjectState.STARTED, null);
                case "acknowledgeRowOutput", "acknowledgeSchemaOutput" -> record(output, CatalogWriteObjectState.ACKNOWLEDGED,
                        (ExactObjectRevision) args[3]);
                case "acknowledgedRowOutput", "acknowledgedSchemaOutput" -> prior.revision().orElseThrow();
                case "confirmRowOutput", "confirmSchemaOutput" -> {
                    var revision = (ExactObjectRevision) args[3];
                    assertThat(prior.revision()).contains(revision);
                    record(output, CatalogWriteObjectState.VERIFIED, revision);
                    yield output.verified(revision, (String) args[4]);
                }
                default -> throw new AssertionError(method);
            };
        }

        private SourceMutationOutput.Recorded record(SourceMutationOutput output, CatalogWriteObjectState state,
                ExactObjectRevision revision) {
            var value = new SourceMutationOutput.Recorded(output, state, Optional.ofNullable(revision));
            outputs.put(output.kind(), value);
            return value;
        }

        private Object applyStorage(String method, Object[] args) throws Exception {
            return switch (method) {
                case "storageType" -> StorageType.S3;
                case "supportsExactVersionReads", "supportsReservedPut" -> true;
                case "requireReservedPutTarget" -> location.exactTarget((String) args[1], (Long) args[2]);
                case "putReservedRevision" -> {
                    var path = (String) args[1];
                    var bytes = ((InputStream) args[2]).readAllBytes();
                    var kind = path.equals(original.reservation().manifestRelativePath())
                            ? SourceMutationOutputKind.MANIFEST : SourceMutationOutputKind.TRANSACTION;
                    assertThat(outputs.get(kind).state()).isEqualTo(CatalogWriteObjectState.STARTED);
                    writes.add(kind);
                    var revision = location.exactRevision(path, "fixture-" + kind.name(), bytes.length);
                    assertThat(payloads.putIfAbsent(revision, bytes)).isNull();
                    yield revision;
                }
                case "statReservedRevision" -> {
                    var revision = (ExactObjectRevision) args[1];
                    var path = location.requireRevisionPath(StorageType.S3, revision);
                    yield new FileStat(path, payloads.get(revision).length, Instant.EPOCH, null, null,
                            revision.versionId(), null, revision.versionId());
                }
                case "openRevisionRange" -> {
                    var revision = (ExactObjectRevision) args[1];
                    reads++;
                    yield new ByteArrayInputStream(payloads.get(revision), Math.toIntExact((Long) args[2]),
                            Math.toIntExact((Long) args[3]));
                }
                default -> throw new AssertionError(method);
            };
        }
    }

    private static Checksum checksum(String hex) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(hex))).build();
    }
}
