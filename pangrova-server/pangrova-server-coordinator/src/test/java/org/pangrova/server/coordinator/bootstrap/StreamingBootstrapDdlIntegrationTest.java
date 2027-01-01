package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.metastore.api.MetadataPage;
import org.pangrova.metastore.client.StreamCheckpointClient.Current;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.streaming.api.checkpoint.StreamDefinition;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Production definition decoding, admission and checkpoint fencing. LiveStreamCheckpoint checks SQL commits. */
class StreamingBootstrapDdlIntegrationTest {
    private static final Scope OWNER = new Scope("tenant", "alice", 1);
    private static final TopicPartitionOffset PARTITION = new TopicPartitionOffset("orders", 0);

    private static Definition revision(Definition original, long epoch, boolean suspended) {
        return new Definition(original.name(), original.checkpoint(), epoch, suspended, original.table(),
                original.original(), original.digest(), original.created(), original.updated().plusSeconds(epoch),
                original.enrollment(), original.progress());
    }

    private static Current candidate(Definition row) {
        return new Current(OWNER, row.name(), row.checkpoint(), row.epoch());
    }

    private record Original(Definition row, byte[] bytes) {
        StreamState decode() throws IOException {
            return MetaStreamDefinitions.decodeOriginal(OWNER, row, bytes);
        }
    }

    private static Original declaration(String name, UUID checkpoint) throws IOException {
        var seed = MetaCdcHistoryTest.definition(MetaCdcHistoryTest.receipts(1, 1));
        var declared = new StreamDefinition(StreamDefinition.VERSION, OWNER.tenant(), OWNER.principal(), name,
                checkpoint, "lake.sales.orders", "kafka", "debezium-json",
                Map.of("bootstrap.servers", "source:9092", "topic", name), Map.of());
        var bytes = JsonMapperFactory.writer().writeValueAsBytes(declared);
        var row = new Definition(name, checkpoint, 0, false, seed.table(), seed.original(),
                Sha256Digests.sha256Hex(bytes), Instant.EPOCH, Instant.EPOCH, Optional.empty(), Optional.empty());
        return new Original(row, bytes);
    }

    @Test
    void createWritesOneCompleteRunningDefinition() throws Exception {
        var original = declaration("orders", UUID.randomUUID());
        var selected = MetaStreamDiscovery.running(candidate(original.row()), List.of(original.row()));
        assertThat(selected).contains(original.row());
        var durable = original.decode();
        assertThat(durable.lifecycleState()).isEqualTo(StreamLifecycleState.RUNNING);
        assertThat(durable.sourceProvider()).isEqualTo("kafka");
        assertThat(durable.sourceFormat()).isEqualTo("debezium-json");
        assertThat(durable.targetTable()).isEqualTo("lake.sales.orders");
        assertThat(durable.creatorIdentity()).isEqualTo(OWNER.principal());
        assertThat(durable.checkpointId()).isEqualTo("stream:" + original.row().checkpoint());
        assertThatThrownBy(() -> MetaStreamDiscovery.running(candidate(original.row()),
                List.of(original.row(), original.row()))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaStreamDefinitions.decodeOriginal(new Scope("other", "alice", 1),
                original.row(), original.bytes())).isInstanceOf(IOException.class);
    }

    @Test
    void anotherCoordinatorCanFenceAndResumeTheSameCheckpoint() throws Exception {
        var receipts = MetaCdcHistoryTest.receipts(3, 3);
        var original = MetaCdcHistoryTest.definition(receipts.subList(0, 2));
        var suspended = revision(original, original.epoch() + 1, true);
        var resumed = revision(suspended, original.epoch() + 2, false);
        assertThat(MetaStreamCheckpoints.vector(original)).containsExactlyEntriesOf(Map.of(PARTITION, 2L));
        assertThat(MetaStreamDiscovery.running(candidate(original), List.of(suspended))).isEmpty();
        assertThatThrownBy(() -> MetaStreamCheckpoints.requireOriginal(original, suspended))
                .isInstanceOf(StaleEpochException.class);
        assertThatThrownBy(() -> MetaStreamCheckpoints.requireOriginal(original, resumed))
                .isInstanceOf(StaleEpochException.class);
        MetaStreamCheckpoints.requireOriginal(resumed, resumed);
        assertThat(MetaStreamCheckpoints.vector(resumed)).isEqualTo(MetaStreamCheckpoints.vector(original));
        var committed = revision(MetaCdcHistoryTest.definition(receipts), resumed.epoch(), false);
        MetaStreamCheckpoints.requireOriginal(resumed, committed);
        var history = new MetaCdcHistory(OWNER, committed, MetaCdcHistoryTest.pages(receipts));
        var fingerprint = HexFormat.of().formatHex(receipts.get(2).getFingerprint().toByteArray());
        assertThat(history.committed(fingerprint).queryId()).isEqualTo("q3");
        assertThat(MetaStreamCheckpoints.vector(committed)).containsExactlyEntriesOf(Map.of(PARTITION, 3L));
        assertThat(MetaStreamDiscovery.running(candidate(committed), List.of())).isEmpty();
    }

    @Test
    void reconnectRebuildsFromCommittedDefinitions() throws Exception {
        var prior = declaration("orders", UUID.randomUUID()).row();
        var current = revision(prior, 2, false);
        var lost = new MetaStreamDiscovery.Scan();
        var page = new MetadataPage<Current, ByteString>(List.of(candidate(prior)), Optional.empty(), Instant.MAX);
        assertThatThrownBy(() -> lost.visit(page, () -> {}, row -> {
            throw new IllegalStateException("Leadership lost while opening source");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(lost.cursor()).contains(candidate(prior).cursor());
        var fresh = new MetaStreamDiscovery.Scan();
        assertThat(fresh.cursor()).isEmpty();
        assertThat(MetaStreamDiscovery.running(candidate(prior), List.of(current))).isEmpty();
        var visible = new ArrayList<Definition>();
        var reloaded = new MetadataPage<Current, ByteString>(List.of(candidate(current)), Optional.empty(), Instant.MAX);
        fresh.visit(reloaded, () -> {}, row ->
                MetaStreamDiscovery.running(row, List.of(current)).ifPresent(visible::add));
        assertThat(visible).containsExactly(current);
    }

    @Test
    void runningPageCannotReactivateSuspendedOrRecreatedStreams() throws Exception {
        var original = declaration("orders", UUID.randomUUID()).row();
        var suspended = revision(original, 1, true);
        var resumed = revision(original, 2, false);
        var replacement = declaration("orders", UUID.randomUUID()).row();
        var selected = candidate(original);
        assertThat(MetaStreamDiscovery.running(selected, List.of())).isEmpty();
        assertThat(MetaStreamDiscovery.running(selected, List.of(original))).contains(original);
        assertThat(MetaStreamDiscovery.running(candidate(suspended), List.of(suspended))).isEmpty();
        assertThat(MetaStreamDiscovery.running(candidate(resumed), List.of(resumed))).contains(resumed);
        assertThat(MetaStreamDiscovery.running(selected, List.of(replacement))).isEmpty();
        assertThatThrownBy(() -> MetaStreamCheckpoints.requireOriginal(original, replacement))
                .isInstanceOf(StaleEpochException.class);
        assertThat(MetaStreamDiscovery.running(candidate(replacement), List.of(replacement))).contains(replacement);
    }

    @Test
    void committedIdleFleetReceivesOneFiniteSweepWithoutRepeatedPeriodicTimers() throws Exception {
        var names = java.util.stream.IntStream.range(0, 9).mapToObj(index -> "orders_" + index).toList();
        var streams = new LinkedHashMap<String, Original>();
        for (int i = 0; i < names.size(); i++) {
            streams.put(names.get(i), declaration(names.get(i), new UUID(0, i + 1)));
        }
        var series = streams.values().stream().map(value -> candidate(value.row())).toList();
        var scan = new MetaStreamDiscovery.Scan();
        var committed = new LinkedHashMap<String, StreamState>();
        var pages = List.of(new MetadataPage<>(series.subList(0, 8), Optional.of(series.get(7).cursor()), Instant.MAX),
                new MetadataPage<Current, ByteString>(series.subList(8, 9), Optional.empty(), Instant.MAX));
        var selected = new ArrayList<String>();
        for (var page : pages) {
            scan.visit(page, () -> {}, row -> MetaStreamDiscovery.running(row,
                    List.of(streams.get(row.name()).row())).ifPresent(def -> selected.add(def.name())));
        }
        assertThat(scan.cursor()).isEmpty();
        assertThat(selected).containsExactlyElementsOf(names);
        for (var name : selected) committed.put(name, streams.get(name).decode());
        var admission = new CdcStreamAdmission(2, Duration.ofSeconds(5));
        var workers = new java.util.ArrayDeque<Runnable>();
        var reconciler = new java.util.ArrayDeque<Runnable>();
        var completed = new java.util.ArrayList<String>();
        var signal = new java.util.concurrent.atomic.AtomicReference<CdcReconcileSignals>();
        // No broker execution is claimed here: a deterministic ordinary idle result
        // isolates finite scheduling after the committed running page is selected.
        java.util.function.Predicate<org.pangrova.streaming.api.checkpoint.StreamState> idle = state -> {
            assertThat(state).isSameAs(committed.get(state.streamName()));
            completed.add(state.streamName());
            return false;
        };
        Runnable hint = () -> signal.get().request();
        signal.set(new CdcReconcileSignals(reconciler::add, () -> true,
                () -> admission.offer(committed, value -> true, workers::add, idle, hint, false)));
        admission.offer(committed, value -> true, workers::add, idle, hint, true);
        for (int pass = 0; pass < 6 && (!workers.isEmpty() || !reconciler.isEmpty()); pass++) {
            assertThat(workers.size()).isLessThanOrEqualTo(2);
            while (!workers.isEmpty()) workers.removeFirst().run();
            assertThat(reconciler.size()).isLessThanOrEqualTo(1);
            if (!reconciler.isEmpty()) reconciler.removeFirst().run();
        }
        assertThat(completed).containsExactlyElementsOf(names);
        assertThat(workers).isEmpty();
        assertThat(reconciler).isEmpty();
        assertThat(admission.activeCount()).isZero();
    }
}
