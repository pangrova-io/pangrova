package org.pangrova.planner.exchange;

import com.google.protobuf.ByteString;
import io.substrait.proto.AggregationPhase;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Type;
import org.pangrova.protocol.function.catalog.FunctionCatalogView;
import org.pangrova.protocol.v2.FunctionKind;
import org.pangrova.protocol.v2.FunctionReferenceContract;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Exact SQL function selection for a state shared by different Workers. */
public record DistributedAggregateSignature(FunctionReferenceContract function, ByteString actualRegistrationSha256,
                                       String implementationBuildId, NamedStruct originalArguments,
                                       Type state, Type result) {

    /** Captures owned message values and registration bytes at the distributed plan boundary. */
    public DistributedAggregateSignature {
        function = Objects.requireNonNull(function).toBuilder().build();
        actualRegistrationSha256 = ByteString.copyFrom(Objects.requireNonNull(actualRegistrationSha256).toByteArray());
        Objects.requireNonNull(implementationBuildId);
        originalArguments = Objects.requireNonNull(originalArguments).toBuilder().build();
        state = Objects.requireNonNull(state).toBuilder().build();
        result = Objects.requireNonNull(result).toBuilder().build();
    }

    @Override
    public FunctionReferenceContract function() {
        return function.toBuilder().build();
    }

    @Override
    public ByteString actualRegistrationSha256() {
        return ByteString.copyFrom(actualRegistrationSha256.toByteArray());
    }

    @Override
    public NamedStruct originalArguments() {
        return originalArguments.toBuilder().build();
    }

    @Override
    public Type state() {
        return state.toBuilder().build();
    }

    @Override
    public Type result() {
        return result.toBuilder().build();
    }

    static Optional<DistributedAggregateSignature> select(List<FunctionCatalogView> catalogues,
            String urn, String name, NamedStruct originalArguments) {
        DistributedAggregateSignature selected = null;
        for (FunctionCatalogView catalogue : catalogues) {
            var candidate = catalogue.findDefinition(FunctionKind.FUNCTION_KIND_AGGREGATE, urn, name);
            if (candidate.isEmpty()) {
                return Optional.empty();
            }
            var definition = candidate.orElseThrow();
            var reference = definition.getRef();
            if (!catalogue.isAvailable(reference)
                    || !definition.getAggregatePhasesList().contains(
                            AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_INTERMEDIATE)
                    || !definition.getAggregatePhasesList().contains(
                            AggregationPhase.AGGREGATION_PHASE_INTERMEDIATE_TO_RESULT)) {
                return Optional.empty();
            }
            var raw = catalogue.bindRawAggregate(reference, originalArguments, Set.of(), false);
            if (raw.signature().getConstantArgumentsList().contains(true)) {
                return Optional.empty();
            }
            var binding = new DistributedAggregateSignature(reference, raw.registration().getContractSha256(),
                    catalogue.manifest().getImplementationBuildId(),
                    originalArguments, raw.binding().intermediate().orElseThrow(), raw.binding().output());
            if (selected != null && !selected.equals(binding)) {
                return Optional.empty();
            }
            selected = binding;
        }
        return Optional.ofNullable(selected);
    }
}
