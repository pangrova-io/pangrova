package org.pangrova.coordinator.materialization;

import java.util.Optional;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.parser.api.enums.IncrementalStrategy;

/** Translates SQL refresh syntax into one indivisible kernel configuration. */
record MaterializationRefreshSelection(RefreshMode mode, Optional<StrategyId> strategy) {

    static MaterializationRefreshSelection from(
            Optional<org.pangrova.parser.api.enums.RefreshMode> requestedMode,
            Optional<IncrementalStrategy> requestedStrategy) {
        RefreshMode mode = requestedMode
                .map(requested -> switch (requested) {
                    case SNAPSHOT, FULL -> RefreshMode.FULL;
                    case AUTO, INCREMENTAL, CDC -> RefreshMode.INCREMENTAL;
                })
                .orElse(RefreshMode.FULL);
        Optional<StrategyId> strategy = requestedStrategy
                .filter(requested -> requested != IncrementalStrategy.AUTO)
                .map(MaterializationRefreshSelection::strategyId);
        if (requestedMode.orElse(null) == org.pangrova.parser.api.enums.RefreshMode.CDC) {
            // CDC describes a specific algorithm, not a request to choose any
            // incremental implementation. Admission still belongs to the kernel.
            if (strategy.isPresent() && !strategy.get().equals(StrategyId.CDC)) {
                throw MaterializationException.requestRejected(
                        "REFRESH_MODE = CDC requires INCREMENTAL_STRATEGY = CDC");
            }
            strategy = Optional.of(StrategyId.CDC);
        }
        return new MaterializationRefreshSelection(mode, strategy);
    }

    private static StrategyId strategyId(IncrementalStrategy requested) {
        return switch (requested) {
            case AUTO -> throw new IllegalArgumentException("AUTO resolves to the unconfigured strategy");
            case APPEND_ONLY -> StrategyId.APPEND_ONLY;
            case PARTITION_REPLACE -> StrategyId.PARTITION_REPLACE;
            case AFFECTED_KEY -> StrategyId.AFFECTED_KEY;
            case CDC -> StrategyId.CDC;
        };
    }
}
