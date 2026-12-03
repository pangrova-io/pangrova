package org.pangrova.parser.api.ast;

import org.pangrova.parser.api.enums.StatementType;

import org.pangrova.parser.api.enums.IncrementalStrategy;
import org.pangrova.parser.api.enums.RefreshMode;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Represents {@code CREATE CONTINUOUS QUERY <name> REFRESH EVERY <interval> AS <query>}.
 *
 * <p>A continuous query is created as a durable dynamic table whose target lag is
 * the declared refresh interval. Refresh is interval-driven by the materialization
 * scheduler; it is not watermark-gated.</p>
 */
public record CreateContinuousQueryStatement(
        Identifier name,
        Query query,
        Duration refreshInterval,
        Optional<RefreshMode> refreshMode,
        Optional<IncrementalStrategy> incrementalStrategy
) implements Statement {

    public CreateContinuousQueryStatement {
        Objects.requireNonNull(name);
        Objects.requireNonNull(query);
        Objects.requireNonNull(refreshMode);
        Objects.requireNonNull(incrementalStrategy);
        if (refreshInterval.isNegative() || refreshInterval.isZero()) {
            throw new IllegalArgumentException("Continuous Query REFRESH EVERY requires a positive interval");
        }
    }

    public CreateContinuousQueryStatement(Identifier name, Query query, Duration refreshInterval) {
        this(name, query, refreshInterval, Optional.empty(), Optional.empty());
    }

    /** A scheduled dynamic table, not a second refresh or checkpoint authority. */
    public CreateDynamicTableStatement asDynamicTable() {
        return new CreateDynamicTableStatement(name, query, refreshInterval,
                refreshMode.or(() -> Optional.of(RefreshMode.FULL)), Optional.empty(), Map.of(), incrementalStrategy);
    }

    @Override
    public StatementType type() {
        return StatementType.CREATE_CONTINUOUS_QUERY;
    }
}
