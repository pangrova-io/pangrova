package org.pangrova.governance.runtime.lineage;

import org.pangrova.governance.api.enums.LineageEventType;

import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.pangrova.query.api.event.QueryCompletedEvent;
import org.pangrova.query.api.event.QueryCreatedEvent;
import org.pangrova.query.api.event.QueryEventListener;

/** Publishes logical query admission and terminal events through the OpenLineage emitter. */
public final class LineageQueryEventListener implements QueryEventListener {
    private final LineageEventEmitter emitter;

    public LineageQueryEventListener(LineageEventEmitter emitter) {
        this.emitter = Objects.requireNonNull(emitter, "emitter");
    }

    @Override
    public void queryCreated(QueryCreatedEvent event) {
        emitter.emitStartEvent(event.queryId(), event.sql(), List.of(), List.of());
    }

    @Override
    public void queryCompleted(QueryCompletedEvent event) {
        var type = switch (event.finalState()) {
            case FINISHED -> LineageEventType.COMPLETE;
            case FAILED -> LineageEventType.FAIL;
            case CANCELLED -> LineageEventType.ABORT;
            default -> throw new IllegalArgumentException("Query lineage requires a terminal state");
        };
        emitter.emitTerminalEvent(type, event.queryId(), event.sql(),
                LineageFacts.datasets(event.lineage().inputs()), LineageFacts.datasets(event.lineage().outputs()),
                event.failureMessage().map(message -> Map.of("error", message)).orElseGet(Map::of));
    }
}
