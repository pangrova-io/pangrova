package org.pangrova.coordinator.query.execution.dispatch.task.stream;

import org.pangrova.coordinator.streaming.enums.EventWorkerCapacity;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.stream.Stream;

/** Explicit public metadata fields, separate from private provider configuration and runtime diagnostics. */
final class StreamMetadataProjection {
    static final List<String> LIST_COLUMNS = List.of(
            "stream_name", "tenant_id", "state", "target_table", "source_format", "created_at");
    static final List<String> DESCRIPTION_COLUMNS = Stream.concat(LIST_COLUMNS.stream(),
            Stream.of("source_provider", "updated_at", "target_kind", "event_worker_capacity")).toList();

    private StreamMetadataProjection() {}

    static TypedRow listing(StreamState state) {
        return publicFields(state).build();
    }

    static TypedRow description(StreamState state, EventWorkerCapacity capacity) {
        return publicFields(state)
                .putString("source_provider", state.sourceProvider())
                .putString("updated_at", state.updatedAt().toString())
                .putString("target_kind", state.targetKind().name())
                .putString("event_worker_capacity", capacity.name())
                .build();
    }

    private static TypedRow.Builder publicFields(StreamState state) {
        return TypedRow.builder()
                .putString("stream_name", state.streamName())
                .putString("tenant_id", state.tenantId())
                .putString("state", state.lifecycleState().name())
                .putString("target_table", state.targetTable())
                .putString("source_format", state.sourceFormat())
                .putString("created_at", state.createdAt().toString());
    }
}
