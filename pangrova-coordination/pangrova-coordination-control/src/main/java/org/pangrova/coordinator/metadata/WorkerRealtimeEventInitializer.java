package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.NativeRealtimeEventInitializationCodec;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.SourceMutationEvidence;
import org.pangrova.protocol.catalog.SourceRealtimeEventInitializationAuthority;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.ObserveRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.scheduler.api.enums.HealthState;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Comparator;
import java.util.Map;
import java.util.Set;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Original official empty event CREATE initialization using the same private mutation and registered Native roles. */
@Internal
public final class WorkerRealtimeEventInitializer {
    private final WorkerNativeDatasetControl.Dependencies dependencies;
    private final NativeDatasetControlClient client;
    private final Qualification qualification;

    /** Separate release evidence: ordinary realtime publication or Dataset proof cannot qualify initialization. */
    public record Qualification(String coordinatorArtifactSha256, Map<StorageType, String> providerAcceptanceSha256,
            String nativeInventorySha256) {
        public Qualification {
            Sha256Digests.requireSha256(coordinatorArtifactSha256, "coordinatorArtifactSha256");
            providerAcceptanceSha256 = Map.copyOf(providerAcceptanceSha256);
            if (providerAcceptanceSha256.isEmpty()
                    || !Set.of(StorageType.S3, StorageType.OSS).containsAll(providerAcceptanceSha256.keySet())) {
                throw new IllegalArgumentException("Realtime initialization needs explicit provider acceptance");
            }
            providerAcceptanceSha256.forEach((provider, digest) ->
                    Sha256Digests.requireSha256(digest, provider + "InitializationAcceptanceSha256"));
            Sha256Digests.requireSha256(nativeInventorySha256, "nativeInventorySha256");
        }
    }

    /** Install only the actual running artifact and its independently qualified Native release cohort. */
    public WorkerRealtimeEventInitializer(String runningArtifactSha256, Qualification qualification,
            WorkerNativeDatasetControl.Dependencies dependencies, NativeDatasetControlClient client) {
        if (!Sha256Digests.equalSha256(runningArtifactSha256, qualification.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException(
                    "Realtime initialization qualification belongs to another actual artifact");
        }
        this.qualification = Objects.requireNonNull(qualification);
        this.dependencies = Objects.requireNonNull(dependencies);
        this.client = Objects.requireNonNull(client);
    }

    /** Two distinct registered qualified processes are required for preparation and observation. */
    public boolean qualified(StorageType provider) {
        return qualification.providerAcceptanceSha256().containsKey(provider)
                && dependencies.workers().get().stream().filter(this::eligible)
                .map(WorkerInfo::workerExecutionIdentity).distinct().limit(2).count() == 2;
    }

    /** Confirm the same registered and independently qualified process that was sealed in the original command. */
    public RealtimeEventInitializationEvidence.CommandProof requirePeer(String workerId, WorkerExecutionIdentity peer,
            RuntimeCommand command) throws InvalidProtocolBufferException {
        requireEnrolled(workerId, peer);
        var proof = RealtimeEventInitializationEvidence.commandProof(command, workerId, peer);
        if (!qualified(StorageObjectScope.requireRemoteProvider(proof.source().datasetUri()))) {
            throw new IllegalStateException("Original realtime initialization provider is not qualified");
        }
        return proof;
    }

    public void requireEnrolled(String workerId, WorkerExecutionIdentity peer) {
        if (dependencies.workers().get().stream().noneMatch(worker -> eligible(worker)
                && worker.workerId().equals(workerId) && peer.equals(worker.workerExecutionIdentity()))) {
            throw new IllegalStateException("Realtime initialization requires its actual qualified registered Worker");
        }
    }

    SourceSnapshot complete(SourceRealtimeEventInitializationIntent intent, CatalogExecutionBinding catalog,
            SecurityContext security, byte[] scope, SourceRealtimeEventInitializationAuthority authority,
            SourceExactClosureAuthority sources, ObjectStoreAccessor storage, ObjectLocation location,
            Supplier<LanceMutationIntent> candidateIdentity, Supplier<SourceMutationLease> leases) throws IOException {
        if (!qualified(StorageObjectScope.requireRemoteProvider(intent.base().reference().datasetUri()))) {
            throw new IllegalStateException("Original realtime initialization provider is not qualified");
        }
        var original = authority.reopenRealtimeInitialization(intent);
        final SourceMutationEvidence.Issuance issued;
        if (original.isPresent()) {
            issued = original.orElseThrow();
            var request = PrepareRealtimeEventInitializationRequest.parseFrom(issued.request().bytes());
            if (!security.equals(request.getSecurity())) {
                throw new IllegalArgumentException("Initialization retry differs from its original admitted principal");
            }
        } else {
            var lease = leases.get();
            lease.requireCurrent().run();
            var worker = select(Optional.empty());
            var transaction = authority.realtimeOriginalTransaction(intent);
            var request = NativeRealtimeEventInitializationCodec.prepare(intent.base().reference(), catalog, security,
                    sources, transaction, candidateIdentity.get(), intent.executionId(), lease.owner(), lease.epoch(),
                    lease.deadline(), worker.workerId(), worker.workerExecutionIdentity().toProto());
            issued = authority.issueRealtimeInitialization(intent,
                    SourceMutationEvidence.Request.event(intent, request),
                    endpoint(worker).toString(), scope);
        }
        var prepared = issued;
        if (issued.joined().isEmpty()) {
            var lease = leases.get();
            var request = PrepareRealtimeEventInitializationRequest.parseFrom(issued.request().bytes());
            lease.requireCurrent().run();
            if (!issued.firstDispatch() || !lease.owner().equals(request.getExecutionOwner())) {
                throw new IllegalStateException("Original realtime initialization outcome is unknown; no redispatch");
            }
            var response = client.call(URI.create(issued.invocation().workerEndpoint()),
                    command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_REALTIME_EVENT_INITIALIZATION, request),
                    request.getDeadlineEpochMs());
            var actual = response.getPayload().unpack(PrepareRealtimeEventInitializationResult.class);
            prepared = authority.joinRealtimeInitialization(intent, issued,
                    SourceMutationEvidence.joinEvent(issued, actual));
        }
        var outputs = SourceMutationOutputWriter.event(authority, intent, prepared, storage, location,
                leases.get().requireCurrent()).stage();
        var verified = new RealtimeEventInitializationEvidence.Verified(outputs.manifest(), outputs.transaction());
        var preparation = PrepareRealtimeEventInitializationRequest.parseFrom(prepared.request().bytes());
        var lease = leases.get();
        lease.requireCurrent().run();
        var observer = select(Optional.of(preparation));
        var observation = RealtimeEventInitializationEvidence.observe(prepared, verified, lease.owner(), lease.epoch(),
                lease.deadline(), observer.workerId(), observer.workerExecutionIdentity().toProto());
        var retained = authority.issueRealtimeObservation(intent, prepared, verified, observation,
                endpoint(observer).toString());
        if (retained.joined().isEmpty()) {
            var wire = ObserveRealtimeEventInitializationRequest.parseFrom(retained.request().bytes());
            if (!retained.firstDispatch() || !lease.owner().equals(wire.getExecutionOwner())) {
                throw new IllegalStateException("Original realtime observer outcome is unknown; no redispatch");
            }
            var response = client.call(URI.create(retained.invocation().workerEndpoint()),
                    command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_REALTIME_EVENT_INITIALIZATION, wire),
                    wire.getDeadlineEpochMs());
            var actual = RealtimeEventInitializationEvidence.reopenObserved(retained.request(),
                    response.getPayload().unpack(
                            org.pangrova.protocol.v2.ObserveRealtimeEventInitializationResult.class)
                            .toByteArray());
            retained = authority.joinRealtimeObservation(intent, prepared, retained, actual);
        }
        leases.get().requireCurrent().run();
        return authority.adoptRealtimeInitialization(intent, prepared, retained);
    }

    /** Select an independently enrolled process for each side of the metadata handoff. */
    public WorkerInfo selectWorker(Optional<WorkerInfo> previous) {
        return selectWhere(worker -> previous.filter(original -> worker.workerId().equals(original.workerId())
                || worker.workerExecutionIdentity().equals(original.workerExecutionIdentity())).isEmpty());
    }

    public String release(StorageType provider) {
        if (!qualified(provider)) throw new IllegalStateException("Missing qualified realtime initialization role");
        return qualification.providerAcceptanceSha256().get(provider);
    }

    /** Invoke only the exact registered target of the already authorized command. */
    public PrepareRealtimeEventInitializationResult prepare(WorkerInfo target,
            PrepareRealtimeEventInitializationRequest request) throws InvalidProtocolBufferException {
        var wire = command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_REALTIME_EVENT_INITIALIZATION, request);
        requirePeer(target.workerId(), target.workerExecutionIdentity(), wire);
        var response = client.call(endpoint(target), wire, request.getDeadlineEpochMs());
        return response.getPayload().unpack(PrepareRealtimeEventInitializationResult.class);
    }

    public RealtimeEventInitializationEvidence.Observed observe(WorkerInfo target,
            RealtimeEventInitializationEvidence.Observation request) throws InvalidProtocolBufferException {
        var wire = command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_REALTIME_EVENT_INITIALIZATION,
                request.request());
        requirePeer(target.workerId(), target.workerExecutionIdentity(), wire);
        var response = client.call(endpoint(target), wire, request.deadlineEpochMs());
        return RealtimeEventInitializationEvidence.reopenObserved(request, response.getPayload().unpack(
                org.pangrova.protocol.v2.ObserveRealtimeEventInitializationResult.class).toByteArray());
    }

    private boolean eligible(WorkerInfo worker) {
        return worker.healthState() == HealthState.ACTIVE && worker.workerExecutionIdentity() != null
                && worker.cdcIngestSupported() && Sha256Digests.equalSha256(qualification.nativeInventorySha256(),
                        Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
    }

    private WorkerInfo select(Optional<PrepareRealtimeEventInitializationRequest> excluded) {
        return selectWhere(worker -> excluded.filter(original -> worker.workerId().equals(original.getTargetWorkerId())
                || worker.workerExecutionIdentity().toProto().equals(original.getTargetWorker())).isEmpty());
    }

    private WorkerInfo selectWhere(java.util.function.Predicate<WorkerInfo> allowed) {
        return dependencies.workers().get().stream().filter(this::eligible).filter(allowed)
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private static URI endpoint(WorkerInfo worker) {
        try {
            return new URI("http", null, worker.host(), worker.httpPort(), "/v1/native-dataset/control", null, null);
        } catch (URISyntaxException malformed) {
            throw new IllegalArgumentException("Invalid registered realtime initialization Worker endpoint", malformed);
        }
    }

    private static RuntimeCommand command(RuntimeCommandType type, com.google.protobuf.Message payload) {
        return RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(type).setPayload(Any.pack(payload)).build();
    }
}
