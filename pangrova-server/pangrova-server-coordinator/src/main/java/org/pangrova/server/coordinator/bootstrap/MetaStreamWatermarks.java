package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.CdcWatermarkState;
import org.pangrova.streaming.api.watermark.CdcWatermarkSnapshot;
import org.pangrova.streaming.coordinator.CommittedWatermarkProjection;

import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

/**
 * Consumes each exact committed Meta watermark snapshot once per maintenance term.
 * The projection store never advances a source without an ACTIVE committed snapshot.
 */
final class MetaStreamWatermarks {
    private final CommittedWatermarkProjection store;

    MetaStreamWatermarks(CommittedWatermarkProjection store) {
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
        if (definition.suspended() || !state.streamName().equals(definition.name()) || state.epoch() != definition.epoch()
                || !state.checkpointId().equals("stream:" + definition.checkpoint())
                || !definition.table().equals(MetaStreamDefinitions.target(state))
                || MetaStreamCheckpoints.snapshot(definition).filter(snapshot::equals).isEmpty()) {
            throw new SecurityException("Changed CDC stream authority");
        }
        if (snapshot.state() != CdcWatermarkState.ACTIVE) return Optional.empty();
        var frontier = snapshot.currentFrontier().orElseThrow(
                () -> new IllegalArgumentException("Active CDC watermark snapshot has no frontier"));
        var key = projectionKey(definition, state, snapshot);
        if (store.load(key).filter(known -> !known.isBefore(frontier)).isPresent()) return Optional.empty();
        requireCurrent.run();
        store.advance(key, frontier);
        return Optional.of(snapshot);
    }

    /** A new maintenance term starts its own exact scan; restarts rebuild from committed Meta snapshots. */
    synchronized void reset() {
        store.reset();
    }

    /** Revisions advance one frontier. Another checkpoint, policy, tenant or table incarnation starts anew. */
    static String projectionKey(Definition definition, StreamState state, CdcWatermarkSnapshot snapshot) {
        var progress = definition.progress().orElseThrow();
        if (progress.getTableUuid().size() != 16 || progress.getAppliedRevision() <= 0) {
            throw new SecurityException("Missing committed CDC watermark target");
        }
        var digest = Sha256Digests.sha256();
        for (var field : new String[]{"pangrova-watermark-v1", state.tenantId(), state.creatorIdentity(),
                definition.name(), definition.checkpoint().toString(), Long.toString(definition.epoch()),
                definition.digest(), snapshot.policyId().toString()}) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return HexFormat.of().formatHex(digest.digest(progress.getTableUuid().toByteArray()));
    }
}
