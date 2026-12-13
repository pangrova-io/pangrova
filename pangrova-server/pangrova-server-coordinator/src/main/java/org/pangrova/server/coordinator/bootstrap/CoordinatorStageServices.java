package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;

import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** Registered host-owned format operations for one TLS listener. Lookup never grants Worker or catalog scope. */
@Internal
public final class CoordinatorStageServices {
    private final Map<Class<?>, Supplier<?>> roles;

    CoordinatorStageServices(Map<Class<?>, Supplier<?>> roles) {
        this.roles = Map.copyOf(roles);
    }

    /** Explicit choice for an already qualified deployment's separate authenticated stage listener. */
    public CompactionStageControlTransport.Endpoint<
            org.pangrova.protocol.catalog.LanceCompactionStageExchange.Call> lanceOrdinaryEndpoint() {
        var operations = require(org.pangrova.coordinator.query.statement.LanceWorkerStageOperations.class);
        return new CompactionStageControlTransport.Endpoint<>(
                org.pangrova.protocol.catalog.LanceCompactionStageExchange.PATH,
                org.pangrova.protocol.catalog.LanceCompactionStageExchange.Call.class, operations::execute);
    }

    /** Reverse lookup for the explicitly installed Lance planner on the same authenticated stage listener. */
    public CompactionStageControlTransport.Endpoint<
            org.pangrova.protocol.catalog.LanceRecordedPlanningCommand> lanceRecordedPlanningEndpoint() {
        var runs = require(LanceRecordedPlanningRuns.class);
        return LanceRecordedPlanningSourceEndpoint.bind(runs::requireOriginal);
    }

    /** Resolve only an explicitly installed host role; an absent role cannot open a listener. */
    public <T> T require(Class<T> type) {
        return type.cast(Optional.ofNullable(roles.get(type)).orElseThrow(
                () -> new IllegalStateException("No qualified operation for " + type.getSimpleName())).get());
    }
}
