package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.coordinator.streaming.MetaCdcPartitionVector;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.StreamCheckpointClient;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamWatermarkPolicy;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.streaming.api.checkpoint.StreamOffsetStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcWatermarkState;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.watermark.CdcWatermarkSnapshot;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Scoped to one selected stream and one maintenance term. Only publication can advance an offset. */
record MetaStreamCheckpoints(CoordinatorMetaRuntime runtime, Scope scope, Definition original,
        CoordinatorProcessFence holder, long term, Instant deadline, MetaCallDeadline workflow,
        Runnable requireCurrent) implements StreamOffsetStore {

    private void require(StreamState state) {
        if (!scope.tenant().equals(state.tenantId()) || !scope.principal().equals(state.creatorIdentity())
                || !original.name().equals(state.streamName()) || state.epoch() != original.epoch()
                || !state.checkpointId().equals("stream:" + original.checkpoint())) {
            throw new SecurityException("Changed CDC stream authority");
        }
        requireCurrent.run();
    }

    private Definition read() {
        requireCurrent.run();
        try {
            var rows = runtime.metadataScope().readList(MetadataListRequest.streamDefinitions(
                    StreamState.READ_SCHEMA, scope, Optional.of(original.name())), deadline, workflow);
            requireCurrent.run();
            if (rows.size() != 1) throw new SecurityException("Stream is no longer visible");
            var row = rows.get(0);
            requireOriginal(original, row);
            return row;
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot read stream progress", failure);
        }
    }

    static void requireOriginal(Definition original, Definition row) {
        if (!row.name().equals(original.name()) || !row.checkpoint().equals(original.checkpoint())
                || row.epoch() != original.epoch() || row.suspended()) {
            throw new StaleEpochException(original.name(), original.epoch());
        }
        if (!row.original().equals(original.original()) || !row.digest().equals(original.digest())
                || !row.table().equals(original.table())) {
            throw new SecurityException("Stream checkpoint has been replaced");
        }
    }

    void requireSelected(Definition selection) {
        if (!read().equals(selection)) throw new IllegalStateException("CDC source selection changed");
    }

    static CdcSourceInventory inventory(StreamEnrollment enrollment) {
        return new CdcSourceInventory(enrollment.getProvider(), enrollment.getIncarnation(),
                enrollment.getPartitionsList().stream().map(row -> new CdcSourceInventory.PartitionExtent(
                        row.getTopic(), row.getPartition(), row.getBegin(), row.getEnd())).toList());
    }

    static Map<TopicPartitionOffset, Long> vector(Definition row) {
        return MetaCdcPartitionVector.from(row.enrollment(), row.progress()).checkpoint().nextOffsets();
    }

    @Override
    public Map<TopicPartitionOffset, Long> loadOffsets(String name) {
        if (!original.name().equals(name)) throw new SecurityException("Different CDC stream");
        var row = read();
        requireHead(row);
        return vector(row);
    }

    Definition freeze(Definition row, StreamEnrollment observation) {
        requireCurrent.run();
        requireOriginal(original, row);
        if (row.enrollment().filter(observation::equals).isPresent()) return row;
        var intent = new StreamCheckpointClient.Selection(scope, row, observation,
                runtime.sourceActor(deadline), holder, term);
        var status = runtime.metadataScope().streamDefinitions().checkpoints().freeze(intent, deadline, workflow);
        if (status instanceof StreamCheckpointClient.Refused refused) {
            if (refused.reason() == Reason.PERMISSION_DENIED) {
                throw new AuthorizationDeniedException("Current CDC stream enrollment authority is required");
            }
            if (refused.reason() == Reason.CONFLICT || refused.reason() == Reason.STALE_ROUTE) {
                throw new StaleEpochException(original.name(), original.epoch());
            }
            throw new IllegalStateException("Stream enrollment refused: " + refused.reason());
        }
        if (!(status instanceof StreamCheckpointClient.Confirmed)) {
            throw new IllegalStateException("Unconfirmed stream enrollment " + status.getClass().getSimpleName());
        }
        var current = read();
        if (current.enrollment().filter(observation::equals).isEmpty()) {
            throw new IllegalStateException("Source enrollment changed after confirmation");
        }
        if (!current.progress().equals(row.progress())) throw new IllegalStateException("CDC progress changed");
        return current;
    }

    @Override
    public Map<TopicPartitionOffset, Long> freezeObservedPositions(StreamState expected,
            CdcSourceInventory inventory, Map<TopicPartitionOffset, CdcInitialPosition> observed) {
        require(expected);
        var row = read();
        requireHead(row);
        var vector = MetaCdcPartitionVector.forObservedSource(expected.sourceProvider(), inventory,
                row.enrollment(), row.progress());
        var enrollment = MetaStreamDiscovery.enrollment(inventory, row.enrollment(), vector, observed);
        return vector(freeze(row, enrollment));
    }

    Optional<CdcSourceCommitIdentity> requireHead(Definition row) {
        requireOriginal(original, row);
        return row.progress().map(progress ->
                committed(row, HexFormat.of().formatHex(progress.getCommitFingerprint().toByteArray())).cdcSource());
    }

    private CdcWriteCheckpoint committed(Definition row, String fingerprint) {
        if (row.progress().isEmpty()) throw new IllegalStateException("No committed CDC position");
        try {
            var history = new MetaCdcHistory(scope, row, (through, before) -> {
                requireCurrent.run();
                var page = runtime.metadataScope().streamDefinitions().readCommits(
                        scope, row, through, before, deadline, workflow);
                requireCurrent.run();
                return page;
            });
            return history.committed(fingerprint);
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot recover original CDC publication", failure);
        }
    }

    /** The scheduled writer must prove its exact execution even when the current head is already newer. */
    void acknowledgeOriginal(MetaScheduledCdc.Grant grant, CdcSourceCommitIdentity source, String fingerprint) {
        var origin = grant.origin();
        if (!origin.checkpoint().equals(original.checkpoint()) || origin.streamEpoch() != original.epoch()
                || !origin.definition().equals(original.digest()) || origin.term() != term
                || origin.generation() != holder.getGeneration() || origin.token() != holder.getToken()
                || origin.authorizationRevision() != scope.authorizationRevision()
                || !grant.initial().subject().equals(new org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner(
                        scope.tenant(), scope.principal()))) {
            throw new SecurityException("CDC publication belongs to another stream or maintenance grant");
        }
        var row = read();
        StreamCheckpointClient.requireTable(row.progress(), grant.tableUuid());
        var receipt = committed(row, fingerprint);
        if (!receipt.queryId().equals(grant.anchor().executionId()) || !source.equals(receipt.cdcSource())) {
            throw new SecurityException("The committed checkpoint differs from the issued CDC window");
        }
        requireCurrent.run();
    }

    @Override
    public Map<TopicPartitionOffset, Long> acknowledgeCommitted(StreamState expected, String commitFingerprint) {
        require(expected);
        var row = read();
        committed(row, commitFingerprint);
        return vector(row);
    }

    @Override
    public List<TopicPartitionOffset> partitionAdvanceOrder(StreamState expected) {
        require(expected);
        var row = read();
        return order(row, requireHead(row));
    }

    static List<TopicPartitionOffset> order(Definition row, Optional<CdcSourceCommitIdentity> prior) {
        var order = new ArrayList<>(vector(row).keySet().stream()
                .sorted(java.util.Comparator.comparing(TopicPartitionOffset::topic)
                        .thenComparingInt(TopicPartitionOffset::partition)).toList());
        prior.ifPresent(source -> {
            if (!source.ranges().isEmpty()) {
                var range = source.ranges().get(source.ranges().size() - 1);
                int last = order.indexOf(new TopicPartitionOffset(range.topic(), range.partition()));
                if (last < 0) throw new IllegalStateException("Unknown committed CDC partition");
                Collections.rotate(order, -last - 1);
            }
        });
        return List.copyOf(order);
    }

    @Override
    public void enrollWatermarkPolicy(StreamState expected, CdcWatermarkPolicy policy) {
        require(expected);
        var row = read();
        var selected = row.enrollment().orElseThrow();
        if (!inventory(selected).equals(policy.inventory())) throw new SecurityException("Changed source inventory");
        var id = policy.policyId();
        var originalId = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        var watermark = StreamWatermarkPolicy.newBuilder().setPolicyId(ByteString.copyFrom(originalId.array()))
                .setSeconds(policy.allowedLateness().getSeconds()).setNanos(policy.allowedLateness().getNano()).build();
        freeze(row, selected.toBuilder().setWatermark(watermark).build());
    }

    private static UUID policyId(StreamWatermarkPolicy policy) {
        var id = policy.getPolicyId().asReadOnlyByteBuffer();
        return new UUID(id.getLong(), id.getLong());
    }

    @Override
    public Optional<CdcWatermarkPolicy> watermarkEnrollment(StreamState stream) {
        require(stream);
        var row = read();
        return watermark(row);
    }

    static Optional<CdcWatermarkPolicy> watermark(Definition row) {
        if (row.progress().filter(progress -> progress.getBlocked()).isPresent()) return Optional.empty();
        return row.enrollment().filter(StreamEnrollment::hasWatermark).map(enrollment -> {
            var policy = enrollment.getWatermark();
            return new CdcWatermarkPolicy(policyId(policy), Duration.ofSeconds(
                    policy.getSeconds(), policy.getNanos()), inventory(enrollment));
        });
    }

    @Override
    public Optional<CdcWatermarkSnapshot> watermarkSnapshot(StreamState stream) {
        require(stream);
        var row = read();
        return snapshot(row);
    }

    /** Fresh committed snapshot and the exact definition revision it belongs to. */
    record ObservedWatermark(Definition definition, CdcWatermarkSnapshot snapshot) {}

    Optional<ObservedWatermark> observeWatermark(StreamState stream) {
        require(stream);
        var row = read();
        return snapshot(row).map(snapshot -> new ObservedWatermark(row, snapshot));
    }

    static Optional<CdcWatermarkSnapshot> snapshot(Definition row) {
        return row.enrollment().filter(StreamEnrollment::hasWatermark).map(enrollment -> {
            var frontier = row.progress().filter(value -> value.hasFrontier())
                    .map(value -> MetaWireCodec.decodeInstant(value.getFrontier()));
            var state = row.progress().filter(value -> value.getBlocked()).isPresent()
                    ? CdcWatermarkState.BLOCKED_UNKNOWN
                    : frontier.isPresent() ? CdcWatermarkState.ACTIVE : CdcWatermarkState.INITIALIZING;
            return new CdcWatermarkSnapshot(policyId(enrollment.getWatermark()), state, frontier);
        });
    }
}
