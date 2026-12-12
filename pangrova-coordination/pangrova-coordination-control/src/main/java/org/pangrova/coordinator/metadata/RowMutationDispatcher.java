package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeRowDeletionObservationCodec;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.SourceRowDeletionAuthority;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ObserveRowDeletionResult;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.io.IOException;
import java.net.URI;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/** Private exact row mutation workflow. The original Worker issuance is never redispatched. */
final class RowMutationDispatcher {
    private final SourceRowDeletionAuthority mutations;
    private final SourceExactClosureAuthority sources;
    private final NativeDatasetControlClient client;

    RowMutationDispatcher(SourceRowDeletionAuthority mutations, SourceExactClosureAuthority sources,
            NativeDatasetControlClient client) {
        this.mutations = Objects.requireNonNull(mutations);
        this.sources = Objects.requireNonNull(sources);
        this.client = Objects.requireNonNull(client);
    }

    SourceSnapshot complete(SourceRowDeletionIntent intent, SourceRowDeletionAuthority.Issued issued,
            ObjectStoreAccessor storage, ObjectLocation location, Supplier<SourceMutationLease> leases,
            Function<URI, URI> observerEndpoint) throws IOException {
        var original = issued;
        if (original.joined().isEmpty()) {
            original = prepare(intent, original, leases.get());
        }
        var lease = leases.get();
        var outputs = SourceMutationOutputWriter.row(mutations, intent, original, storage, location,
                lease.requireCurrent()).stage();
        // A new read-only observation may run after a prior joined producer or ownership recovery.
        var observationLease = leases.get();
        observationLease.requireCurrent().run();
        var observation = NativeRowDeletionObservationCodec.bind(original.reservation(), original.request(),
                original.joined().orElseThrow(), outputs.manifest(), outputs.transaction(), observationLease.owner(),
                observationLease.epoch(), observationLease.deadline());
        var producer = URI.create(original.invocation().workerEndpoint());
        var observer = observerEndpoint.apply(producer);
        if (producer.equals(observer)) {
            throw new NativeDatasetWorkerUnavailableException();
        }
        var response = client.call(observer,
                command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION, observation),
                observationLease.deadline());
        var result = response.getPayload().unpack(ObserveRowDeletionResult.class);
        var qualified = NativeRowDeletionObservationCodec.qualify(original, observation, result, sources);
        observationLease.requireCurrent().run();
        return mutations.adoptRowDeletion(intent, original, qualified);
    }

    private SourceRowDeletionAuthority.Issued prepare(SourceRowDeletionIntent intent,
            SourceRowDeletionAuthority.Issued issued, SourceMutationLease lease) throws IOException {
        lease.requireCurrent().run();
        var original = issued.request();
        if (!issued.firstDispatch() || !lease.owner().equals(original.getExecutionOwner())) {
            throw new IllegalStateException("Original row preparation outcome is unknown; no redispatch");
        }
        var response = client.call(URI.create(issued.invocation().workerEndpoint()),
                command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE, original),
                original.getDeadlineEpochMs());
        var result = response.getPayload().unpack(PrepareRowDeleteResult.class);
        NativeDatasetMutationCodec.requireCandidate(original, result);
        return mutations.joinRowDeletion(intent, issued, result);
    }

    private static RuntimeCommand command(RuntimeCommandType type, com.google.protobuf.Message payload) {
        return RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(type).setPayload(Any.pack(payload)).build();
    }
}
