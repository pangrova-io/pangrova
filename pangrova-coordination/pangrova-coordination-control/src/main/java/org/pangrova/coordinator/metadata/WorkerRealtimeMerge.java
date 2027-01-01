package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.NativeRealtimeMergeCodec;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Generation;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Prepared;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceRealtimeMergeRequest;
import org.pangrova.protocol.v2.LanceRealtimeMergeResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Comparator;
import java.util.function.Predicate;

/** One admitted generation on the enrolled event channel. No publication or write rights come from the read pin. */
@Internal
public final class WorkerRealtimeMerge {
    private final WorkerNativeDatasetControl.Dependencies dependencies;
    private final NativeDatasetControlClient client;
    private final Predicate<WorkerInfo> eligible;

    WorkerRealtimeMerge(WorkerNativeDatasetControl.Dependencies dependencies, NativeDatasetControlClient client,
            Predicate<WorkerInfo> eligible) {
        this.dependencies = dependencies;
        this.client = client;
        this.eligible = eligible;
    }

    /** The registered peer and original catalog independently prove every call, including local retirement. */
    public LanceRealtimeMergeRequest requirePeer(String workerId, WorkerExecutionIdentity peer, RuntimeCommand command)
            throws InvalidProtocolBufferException {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getCommandType() != RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_MERGE
                || !command.getUnknownFields().asMap().isEmpty() || command.getWorkerLocalStorageBindingsCount() != 0
                || !command.getPayload().getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Realtime merge requires its original canonical Worker command");
        }
        var request = command.getPayload().unpack(LanceRealtimeMergeRequest.class);
        NativeRealtimeMergeCodec.requireRequest(request);
        var target = target(request);
        if (!workerId.equals(target.workerId()) || !peer.equals(target.workerExecutionIdentity())
                || !command.equals(command(request))) {
            throw new SecurityException("Realtime merge requires the issued Worker and exact original bytes");
        }
        return request;
    }

    /** Controlled entry for the existing streaming owner, after it has pinned the full authorized stage. */
    public SourceSnapshot materialize(Generation generation, RealtimeMergeAuthority authority,
            ObjectStoreAccessor storage, ObjectLocation location, Runnable requireCurrent) throws IOException {
        var writer = target(generation.prepare());
        var observer = dependencies.workers().get().stream().filter(eligible)
                .filter(worker -> !worker.workerId().equals(writer.workerId())
                        && !worker.workerExecutionIdentity().equals(writer.workerExecutionIdentity()))
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        if (!location.revisionScopeSha256().equals(generation.source().reference().exactRevisionScopeSha256())
                || !storage.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Realtime merge requires the original exact metadata provider");
        }
        var prepared = new Prepared(generation, invoke(generation, authority, generation.prepare(), requireCurrent));
        var ack = invoke(generation, authority, prepared.put(), requireCurrent).getAcknowledged();
        var data = prepared.data().verified(ObjectRevisionCodec.decode(ack.getRevision()), prepared.data().sha256());
        var metadata = SourceMutationOutputWriter.merge(authority.mergeMetadata(prepared), storage,
                location, requireCurrent).stage();
        var observation = prepared.observe(metadata.manifest(), metadata.transaction(), data,
                observer.workerId(), observer.workerExecutionIdentity().toProto());
        invoke(generation, authority, observation, requireCurrent);
        invoke(generation, authority, prepared.retire(), requireCurrent);
        requireCurrent.run();
        return authority.adoptMerge(generation);
    }

    private LanceRealtimeMergeResult invoke(Generation generation, RealtimeMergeAuthority authority,
            LanceRealtimeMergeRequest request, Runnable requireCurrent) throws InvalidProtocolBufferException {
        requireCurrent.run();
        var worker = target(request);
        var endpoint = endpoint(worker);
        var issued = authority.issueMerge(generation, request, endpoint.toString());
        try {
            if (issued.joined().isPresent()) return issued.joined().orElseThrow();
            requireCurrent.run();
            var response = client.call(endpoint, command(request), request.getPlan().getDeadlineEpochMs());
            var result = response.getPayload().unpack(LanceRealtimeMergeResult.class);
            NativeRealtimeMergeCodec.requireResult(request, result);
            authority.joinMerge(generation, request, result);
            return result;
        } finally {
            authority.closeDispatch(issued);
        }
    }

    private WorkerInfo target(LanceRealtimeMergeRequest request) {
        var plan = request.getPlan();
        String id = request.hasObserve() ? request.getObserve().getObserverWorkerId() : plan.getTargetWorkerId();
        var identity = request.hasObserve() ? request.getObserve().getObserverWorker() : plan.getTargetWorker();
        return dependencies.workers().get().stream().filter(eligible)
                .filter(worker -> worker.workerId().equals(id)
                        && worker.workerExecutionIdentity().toProto().equals(identity))
                .findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private static URI endpoint(WorkerInfo worker) {
        try {
            return new URI("http", null, worker.host(), worker.httpPort(), "/v1/native-dataset/control", null, null);
        } catch (URISyntaxException malformed) {
            throw new IllegalArgumentException("Invalid registered realtime merge Worker endpoint", malformed);
        }
    }

    private static RuntimeCommand command(LanceRealtimeMergeRequest request) {
        return RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_MERGE)
                .setPayload(Any.pack(request)).build();
    }
}
