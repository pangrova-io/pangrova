package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.stage.FrozenStageReadCommand;
import org.pangrova.protocol.stage.FrozenStageReadSourceExchange;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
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

    /** Reverse lookup for the independently installed FILE read role on the authenticated listener. */
    public CompactionStageControlTransport.Endpoint<FrozenStageReadCommand> frozenStageReadEndpoint() {
        var runs = require(FrozenStageReadRuns.class);
        return FrozenStageReadSourceEndpoint.bind(runs::requireOriginal);
    }

    /** The same qualified read role owns claim and current-state callbacks on the same private transport. */
    public List<CompactionStageControlTransport.Endpoint<?>> frozenStageReadEndpoints() {
        var runs = require(FrozenStageReadRuns.class);
        return List.of(frozenStageReadEndpoint(),
                new CompactionStageControlTransport.Endpoint<>(FrozenStageReadSourceExchange.PAGE_PATH,
                        FrozenStageReadSourceExchange.PageRequest.class, (peer, request) ->
                                CompactionStageFrames.encode(runs.page(peer, request),
                                        FrozenStageReadSourceExchange.MAX_PAGE_BYTES),
                        FrozenStageReadCommand.MAX_BYTES),
                new CompactionStageControlTransport.Endpoint<>(FrozenStageReadSourceExchange.JOINED_PATH,
                        FrozenStageReadCommand.Observation.class, (peer, observed) ->
                                CompactionStageFrames.encode(runs.recordJoined(peer, observed),
                                        FrozenStageReadCommand.MAX_BYTES),
                        FrozenStageReadCommand.MAX_BYTES),
                new CompactionStageControlTransport.Endpoint<>(FrozenStageReadSourceExchange.STOPPED_PATH,
                        FrozenStageReadSourceExchange.StoppedBeforeStorage.class, (peer, stopped) ->
                                CompactionStageFrames.encode(runs.recordStopped(peer, stopped),
                                        FrozenStageReadCommand.MAX_BYTES),
                        FrozenStageReadCommand.MAX_BYTES),
                new CompactionStageControlTransport.Endpoint<>(FrozenStageReadSourceExchange.DRAINED_PATH,
                        FrozenStageReadSourceExchange.StoppedAfterStorageJoined.class, (peer, drained) ->
                                CompactionStageFrames.encode(runs.recordDrained(peer, drained),
                                        FrozenStageReadCommand.MAX_BYTES),
                        FrozenStageReadCommand.MAX_BYTES),
                frozenStageReadClaimEndpoint(FrozenStageReadSourceExchange.CLAIM_PATH,
                        runs::claim),
                frozenStageReadClaimEndpoint(FrozenStageReadSourceExchange.CHECK_PATH,
                        runs::checkClaim));
    }

    private static CompactionStageControlTransport.Endpoint<FrozenStageReadCommand>
            frozenStageReadClaimEndpoint(String path, BiFunction<
                    IssuedCompactionStages.Peer,
                    FrozenStageReadCommand,
                    FrozenStageReadSourceExchange.Claimed> action) {
        int bound = FrozenStageReadCommand.MAX_BYTES;
        return new CompactionStageControlTransport.Endpoint<>(path,
                FrozenStageReadCommand.class, (peer, command) ->
                        CompactionStageFrames.encode(action.apply(peer, command), bound),
                bound);
    }

    /** Compose the listener's routes with each independently installed FILE role, including retained reads. */
    public List<CompactionStageControlTransport.Endpoint<?>> withFrozenStageRead(
            List<CompactionStageControlTransport.Endpoint<?>> existing) {
        var routes = new java.util.ArrayList<>(existing);
        if (roles.containsKey(FrozenStageReadRuns.class)) routes.addAll(frozenStageReadEndpoints());
        if (roles.containsKey(RetainedStageFileRuns.class)) {
            routes.addAll(require(RetainedStageFileRuns.class).endpoints());
        }
        return List.copyOf(routes);
    }

    /** Resolve only an explicitly installed host role; an absent role cannot open a listener. */
    public <T> T require(Class<T> type) {
        return type.cast(Optional.ofNullable(roles.get(type)).orElseThrow(
                () -> new IllegalStateException("No qualified operation for " + type.getSimpleName())).get());
    }
}
