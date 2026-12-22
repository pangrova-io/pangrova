package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeSchemaMutationObservationCodec;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ObserveSchemaMutationResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.io.IOException;
import java.net.URI;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/** Exact metadata-only schema publication using the original SDK issuance and independent observation. */
final class SchemaMutationDispatcher {
    private final SourceSchemaMutationAuthority mutations;
    private final SourceExactClosureAuthority sources;
    private final NativeDatasetControlClient client;

    SchemaMutationDispatcher(SourceSchemaMutationAuthority mutations, SourceExactClosureAuthority sources,
            NativeDatasetControlClient client) {
        this.mutations = Objects.requireNonNull(mutations);
        this.sources = Objects.requireNonNull(sources);
        this.client = Objects.requireNonNull(client);
    }

    SourceSnapshot complete(SourceSchemaEvolutionIntent intent, SourceSchemaMutationAuthority.Issued issued,
            ObjectStoreAccessor storage, ObjectLocation location, Supplier<SourceMutationLease> leases,
            Function<URI, URI> observerEndpoint) throws IOException {
        var original = issued;
        if (original.joined().isEmpty()) {
            original = prepare(intent, original, leases.get());
        }
        var lease = leases.get();
        var outputs = SourceMutationOutputWriter.schema(mutations, intent, original, storage, location,
                lease.requireCurrent()).stage();
        var observationLease = leases.get();
        observationLease.requireCurrent().run();
        var observation = NativeSchemaMutationObservationCodec.bind(original, outputs.manifest(),
                outputs.transaction(), outputs.data(), observationLease.owner(), observationLease.epoch(),
                observationLease.deadline());
        var response = client.call(observerEndpoint.apply(URI.create(original.invocation().workerEndpoint())),
                command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION, observation),
                observationLease.deadline());
        var result = response.getPayload().unpack(ObserveSchemaMutationResult.class);
        var proof = NativeSchemaMutationObservationCodec.proof(intent, original, observation, result, sources);
        observationLease.requireCurrent().run();
        return mutations.adoptSchemaMutation(intent, original, proof);
    }

    private SourceSchemaMutationAuthority.Issued prepare(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, SourceMutationLease lease) throws IOException {
        lease.requireCurrent().run();
        var original = issued.request();
        if (!issued.firstDispatch() || !lease.owner().equals(original.getExecutionOwner())) {
            throw new IllegalStateException("Original schema preparation outcome is unknown; no redispatch");
        }
        var response = client.call(URI.create(issued.invocation().workerEndpoint()),
                command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_SCHEMA_EVOLUTION, original),
                original.getDeadlineEpochMs());
        var result = response.getPayload().unpack(PrepareSchemaEvolutionResult.class);
        NativeDatasetMutationCodec.requireCandidate(original, result);
        return mutations.joinSchemaMutation(intent, issued, result);
    }

    private static RuntimeCommand command(RuntimeCommandType type, com.google.protobuf.Message payload) {
        return RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(type).setPayload(Any.pack(payload)).build();
    }
}
