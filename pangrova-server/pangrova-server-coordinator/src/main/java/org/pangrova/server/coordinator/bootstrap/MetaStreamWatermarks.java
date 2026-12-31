package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.CdcWatermarkState;
import org.pangrova.streaming.api.watermark.CdcWatermarkSnapshot;
import org.pangrova.streaming.api.watermark.WatermarkStore;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Consumes each exact committed Meta watermark snapshot once per maintenance term.
 * The projection store never advances a source without an ACTIVE committed snapshot.
 */
final class MetaStreamWatermarks {
    record Identity(String tenant, String principal, String stream, UUID checkpoint, long streamEpoch,
                    String originalKey, String originalVersion, String definitionDigest, long appliedRevision,
                    UUID policyId, CdcWatermarkState state, Instant frontier) {}

    private final WatermarkStore store;
    private final Map<String, Identity> consumed = new HashMap<>();

    MetaStreamWatermarks(WatermarkStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    /** A snapshot is due only when it is exactly authorized, active and ahead of the stored projection. */
    synchronized Optional<CdcWatermarkSnapshot> consume(Definition definition, StreamState state,
            CdcWatermarkSnapshot snapshot, Runnable requireCurrent) {
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(requireCurrent, "requireCurrent");
        requireCurrent.run();
        if (!state.streamName().equals(definition.name()) || state.epoch() != definition.epoch()
                || !state.checkpointId().equals("stream:" + definition.checkpoint())) {
            throw new SecurityException("Changed CDC stream authority");
        }
        if (snapshot.state() != CdcWatermarkState.ACTIVE) return Optional.empty();
        var frontier = snapshot.currentFrontier().orElseThrow(
                () -> new IllegalArgumentException("Active CDC watermark snapshot has no frontier"));
        var identity = identity(definition, state, snapshot, frontier);
        var key = state.tenantId() + "/" + state.creatorIdentity() + "/" + definition.name();
        if (identity.equals(consumed.get(key))) return Optional.empty();
        if (store.load(state.targetTable()).filter(known -> !known.isBefore(frontier)).isPresent()) {
            consumed.put(key, identity);
            return Optional.empty();
        }
        requireCurrent.run();
        store.advance(state.targetTable(), frontier);
        consumed.put(key, identity);
        return Optional.of(snapshot);
    }

    /** A new maintenance term starts its own exact scan; restarts rebuild from committed Meta snapshots. */
    synchronized void reset() {
        consumed.clear();
    }

    private static Identity identity(Definition definition, StreamState state, CdcWatermarkSnapshot snapshot,
            Instant frontier) {
        var original = definition.original();
        var progress = definition.progress();
        return new Identity(state.tenantId(), state.creatorIdentity(), definition.name(), definition.checkpoint(),
                definition.epoch(), original.objectKey(), original.versionId(), definition.digest(),
                progress.map(value -> value.getAppliedRevision()).orElse(0L), snapshot.policyId(),
                snapshot.state(), frontier);
    }
}
