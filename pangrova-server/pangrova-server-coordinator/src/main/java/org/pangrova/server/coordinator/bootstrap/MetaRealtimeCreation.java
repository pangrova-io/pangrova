package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.coordinator.metadata.WorkerRealtimeEventInitializer;
import org.pangrova.coordinator.metadata.WorkerRealtimeGenesis;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.RealtimeEventPostingClient;
import org.pangrova.metastore.client.RealtimeEventPublicationClient.Genesis;
import org.pangrova.metastore.client.RealtimeEventPublicationClient.MetadataPair;
import org.pangrova.metastore.client.RealtimeEventPublicationClient.Original;
import org.pangrova.protocol.catalog.NativeRealtimeEventInitializationCodec;
import org.pangrova.protocol.catalog.NativeRealtimeGenesisCodec;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Observation;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Verified;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.SecurityContext;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** One admitted CREATE owns the empty Lance transaction and the independently observed MemWAL successor. */
final class MetaRealtimeCreation {
    private final CoordinatorMetaRuntime runtime;
    private final WorkerRealtimeEventInitializer workers;
    private final NativeDatasetControlClient client;
    private final OrdinaryPublicationStorage storage;

    // Callback routing only. Every invocation must also match the current persisted event step.
    private final ConcurrentHashMap<String, Dispatch> active = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, GenesisDispatch> genesis = new ConcurrentHashMap<>();
    private record GenesisDispatch(Genesis issued, RuntimeCommand command) {}
    private record Dispatch(Original original, Optional<Observation> observation) {}

    MetaRealtimeCreation(CoordinatorMetaRuntime runtime, WorkerRealtimeEventInitializer workers,
            NativeDatasetControlClient client, OrdinaryPublicationStorage storage) {
        this.runtime = runtime;
        this.workers = workers;
        this.client = client;
        this.storage = storage;
    }

    void requireQualified() {
        workers.release(StorageType.S3);
    }

    private AutoCloseable register(Creation call, RuntimeCommand command) {
        DatasetSchemaFingerprintRequest request;
        try {
            request = command.getPayload().unpack(DatasetSchemaFingerprintRequest.class);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid event genesis command", malformed);
        }
        var issued = new Genesis(call.declaration(), call.release(), request);
        var input = request.getEventGenesis();
        String id = input.getExecutionId();
        call.check();
        if (input.getControlEpoch() != runtime.executionAuthorityEpoch()
                || !CatalogExecutionBindingFactory.from(call.catalog()).equals(request.getCatalog())) {
            throw new SecurityException("Realtime CREATE catalog or authority epoch changed");
        }
        runtime.streamDefinitions().eventPublications().issueGenesis(issued, call.deadline(), call.workflow());
        var pending = new GenesisDispatch(issued, command);
        if (genesis.putIfAbsent(id, pending) != null) {
            throw new IllegalStateException("Realtime genesis already in flight");
        }
        return () -> genesis.remove(id, pending);
    }

    void requireGenesis(String id, WorkerExecutionIdentity peer, RuntimeCommand command)
            throws InvalidProtocolBufferException {
        var request = command.getPayload().unpack(DatasetSchemaFingerprintRequest.class);
        NativeRealtimeGenesisCodec.requireRequest(request);
        var input = request.getEventGenesis();
        var pending = genesis.get(input.getExecutionId());
        if (pending == null || !pending.command().equals(command)
                || !input.getTargetWorkerId().equals(id) || !input.getTargetWorker().equals(peer.toProto())
                || input.getControlEpoch() != runtime.executionAuthorityEpoch()
                || !pending.issued().release().equals(workers.release(StorageType.S3))) {
            throw new SecurityException("No original realtime CREATE for this Worker and execution");
        }
        workers.requireEnrolled(id, peer);
        var deadline = Instant.ofEpochMilli(request.getDeadlineEpochMs());
        var call = new RealtimeEventPostingClient.Call(runtime.sourceActor(deadline), deadline,
                MetaCallDeadline.start(deadline, Duration.ofSeconds(5)));
        runtime.streamDefinitions().eventPublications().requireGenesis(call, pending.issued());
        if (genesis.get(input.getExecutionId()) != pending) throw new SecurityException("Genesis retired");
    }

    void requireCurrent(RealtimeEventInitializationEvidence.CommandProof proof) {
        var current = active.get(proof.executionId());
        if (current == null) throw new SecurityException("No active realtime CREATE for the original execution");
        current.observation().ifPresentOrElse(proof::requireObservation,
                () -> proof.requirePreparation(current.original().preparation()));
        var deadline = Instant.ofEpochMilli(proof.deadlineEpochMs());
        var call = new RealtimeEventPostingClient.Call(runtime.sourceActor(deadline), deadline,
                MetaCallDeadline.start(deadline, Duration.ofSeconds(5)));
        runtime.streamDefinitions().eventPublications().requireCurrent(call, current.original(), current.observation());
        if (active.get(proof.executionId()) != current) throw new SecurityException("Realtime dispatch retired");
    }

    private record Creation(CatalogDescriptor catalog, LanceDeclarationClient.Intent declaration, String release,
            long epoch, Instant deadline, MetaCallDeadline workflow, Runnable requireCurrent) {
        void check() {
            workflow.limit(deadline);
            requireCurrent.run();
        }
    }

    void initialize(CatalogDescriptor catalog, SourceTableState declaration, ConnectorTableMetadata definition,
            LanceDeclarationClient.Intent intent, Optional<Path> plugins, Instant deadline,
            MetaCallDeadline workflow, Runnable requireCurrent) {
        var call = new Creation(catalog, intent, workers.release(StorageType.S3),
                runtime.executionAuthorityEpoch(), deadline, workflow, requireCurrent);
        var security = SecurityContext.newBuilder().setTenantId(intent.source().tenant())
                .setPrincipal(intent.actor()).build();
        var writer = workers.selectWorker(Optional.empty());
        String membership = Genesis.membership(intent);
        var anchor = intent.owner().anchor();
        call.check();
        var empty = WorkerRealtimeGenesis.prepare(catalog, declaration, definition.typedColumns(),
                security, anchor, call.epoch(), writer, membership, anchor.acquiredAt().toEpochMilli(),
                deadline.toEpochMilli(), client, command -> register(call, command));
        var pair = new MetadataPair(intent, call.release(), 1, membership, writer.workerId(),
                writer.workerExecutionIdentity().toProto(), empty.requestSha256(), empty.responseSha256(),
                transactionUuid(membership), empty.transaction(), empty.manifest());
        if (!pair.transactionPath().equals(empty.transactionRelativePath())) {
            throw new SecurityException("Unexpected initial event transaction name");
        }
        var first = transfer(call, declaration, pair);
        var base = MetaLanceCreation.installed(plugins, format -> format.project(catalog.name(), declaration, 1, 0));
        var accepted = new AcceptedSourceSnapshot(catalog.sourceDeclaration().deployment(),
                intent.source().tenant(), base.tableId(), base.generation(), base.datasetUri(), 1,
                pair.manifestPath(), HexFormat.of().parseHex(first.manifest().sha256()), base.schemaSha256(),
                first.manifest().revision().sizeBytes(), "V2", membership, catalog.revision(),
                intent.source().exactStorageScopeSha256());
        try {
            initializeStore(call, base, accepted, first, security, writer);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed original realtime initialization evidence", malformed);
        }
    }

    private Verified transfer(Creation call, SourceTableState base, MetadataPair pair) {
        return runtime.streamDefinitions().eventPublications().transfer(pair,
                (path, bytes, enter) -> storage.transferEvent(call.catalog(), base, path, bytes, () -> {
                    call.check();
                    enter.run();
                }), call.deadline(), call.workflow());
    }

    private void initializeStore(Creation call, SourceTableState base, AcceptedSourceSnapshot accepted,
            Verified first, SecurityContext security, WorkerInfo creator) throws InvalidProtocolBufferException {
        var declaration = call.declaration();
        var anchor = declaration.owner().anchor();
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()).build();
        var id = anchor.executionId();
        var writer = workers.selectWorker(Optional.of(creator));
        var membership = Sha256Digests.sha256Hex("pangrova.event.memwal.v2:" + declaration.statementSha256());
        var intent = LanceMutationIntent.newBuilder().setPublicationIntentId(membership)
                .setTransactionUuid(transactionUuid(membership))
                .setTimestampEpochNanos(Math.multiplyExact(anchor.acquiredAt().toEpochMilli(), 1_000_000L)).build();
        var request = NativeRealtimeEventInitializationCodec.prepareEmpty(accepted,
                CatalogExecutionBindingFactory.from(call.catalog()), security, first, intent,
                id, owner, call.epoch(), call.deadline().toEpochMilli(),
                writer.workerId(), writer.workerExecutionIdentity().toProto());
        var original = new Original(declaration.owner(), declaration.acceptanceSha256(),
                declaration.authorizationRevision(), declaration.source().schema(), declaration.source().table(),
                call.release(), request);
        var events = runtime.streamDefinitions().eventPublications();
        call.check();
        events.prepare(original, call.deadline(), call.workflow());
        var result = invoke(call, new Dispatch(original, Optional.empty()), () -> workers.prepare(writer, request));
        var candidate = NativeRealtimeEventInitializationCodec.requireCandidate(request, result);
        var pair = new MetadataPair(declaration, call.release(), 2, membership, writer.workerId(),
                request.getTargetWorker(), digest(request), digest(result), intent.getTransactionUuid(),
                result.getTransactionBytes(), candidate.getCandidateManifestBytes());
        var reservation = new SourcePublicationReservation(base, id, membership, pair.manifestPath(),
                Optional.of(accepted), accepted.exactRevisionScopeSha256());
        var receipts = transfer(call, base, pair);
        var observer = workers.selectWorker(Optional.of(writer));
        var observation = RealtimeEventInitializationEvidence.observe(reservation, request, result, receipts, owner,
                call.epoch(), call.deadline().toEpochMilli(), observer.workerId(),
                observer.workerExecutionIdentity().toProto());
        call.check();
        events.observe(original, observation, call.deadline(), call.workflow());
        var observed = invoke(call, new Dispatch(original, Optional.of(observation)),
                () -> workers.observe(observer, observation));
        call.check();
        events.adopt(original, observation, observed, call.deadline(), call.workflow());
    }

    private static String transactionUuid(String membership) {
        return NativeRealtimeGenesisCodec.transactionUuid(ByteString.copyFrom(HexFormat.of().parseHex(membership)));
    }

    private static ByteString digest(com.google.protobuf.MessageLite message) {
        return ByteString.copyFrom(Sha256Digests.sha256().digest(message.toByteArray()));
    }

    @FunctionalInterface
    private interface Command<T> {
        T send() throws InvalidProtocolBufferException;
    }

    private <T> T invoke(Creation call, Dispatch step, Command<T> command) throws InvalidProtocolBufferException {
        var id = step.original().owner().anchor().executionId();
        if (active.putIfAbsent(id, step) != null) throw new IllegalStateException("Realtime CREATE already in flight");
        try {
            call.check();
            return command.send();
        } finally {
            active.remove(id, step);
        }
    }
}
