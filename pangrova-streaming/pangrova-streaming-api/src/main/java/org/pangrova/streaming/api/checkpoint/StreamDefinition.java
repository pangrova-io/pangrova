package org.pangrova.streaming.api.checkpoint;

import org.pangrova.streaming.api.enums.StreamLifecycleState;

import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/** The original stream declaration stored with Meta; progress and lifecycle observations are not declarations. */
public record StreamDefinition(int version, String tenant, String owner, String name, UUID checkpoint,
        String target, String provider, String format, Map<String, String> source, Map<String, String> properties) {
    public static final int VERSION = 1;
    public static final String CHECKPOINT_PREFIX = "stream:";

    public StreamDefinition {
        source = sortedCopy(source);
        properties = sortedCopy(properties);
    }

    private static Map<String, String> sortedCopy(Map<String, String> values) {
        // Preserve the old reader's handling of absent options when it constructs the state.
        return values == null ? null : Collections.unmodifiableMap(new TreeMap<>(values));
    }

    /** Freeze the declared source and stream options in their original stable serialization order. */
    public static StreamDefinition from(StreamState state, UUID checkpoint) {
        return new StreamDefinition(VERSION, state.tenantId(), state.creatorIdentity(), state.streamName(), checkpoint,
                state.targetTable(), state.sourceProvider(), state.sourceFormat(),
                state.sourceProperties(), state.streamProperties());
    }

    /** Restore the SQL state using the current lifecycle and times observed for this original declaration. */
    public StreamState materialize(boolean suspended, long epoch, Instant created, Instant updated) {
        return StreamState.builder().streamName(name).tenantId(tenant).creatorIdentity(owner)
                .checkpointId(CHECKPOINT_PREFIX + checkpoint).targetTable(target).sourceProvider(provider)
                .sourceFormat(format).sourceProperties(source).streamProperties(properties)
                .schemaVersion(version).createdAt(created).updatedAt(updated).epoch(epoch)
                .lifecycleState(suspended ? StreamLifecycleState.SUSPENDED : StreamLifecycleState.RUNNING)
                .coordinatorId("").build();
    }
}
