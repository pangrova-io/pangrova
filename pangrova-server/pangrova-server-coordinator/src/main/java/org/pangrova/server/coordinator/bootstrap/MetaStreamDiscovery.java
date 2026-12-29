package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.streaming.CdcTaskPlanner.SourceOffsets;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.StreamCheckpointClient;
import org.pangrova.metastore.client.StreamCheckpointClient.Current;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** A maintenance term discovers and enrolls physical sources. No read or write task is issued here. */
final class MetaStreamDiscovery implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(MetaStreamDiscovery.class);
    private static final Duration INTERVAL = Duration.ofSeconds(10);
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;
    private final Supplier<OptionalLong> held;
    private final MetaSourceObjects objects;
    private final CdcSourceRegistry sources;
    private final ScheduledExecutorService scheduler;
    private volatile ScheduledFuture<?> active;

    MetaStreamDiscovery(CoordinatorMetaRuntime runtime, Supplier<OptionalLong> held, MetaSourceObjects objects) {
        this.runtime = runtime;
        this.held = held;
        this.objects = objects;
        sources = CdcSourceRegistry.discover(getClass().getClassLoader());
        scheduler = ManagedExecutorFactory.newSingleThreadScheduledExecutor("stream-discovery");
    }

    synchronized void start() {
        if (active != null) throw new IllegalStateException("Stream discovery already active");
        var scan = new Scan();
        active = scheduler.scheduleWithFixedDelay(
                () -> ExecutorDrain.runOwned(scheduler, () -> discover(scan)),
                0, INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
    }

    synchronized void stop() {
        if (active != null) active.cancel(false);
        active = null;
    }

    @Override
    public void close() {
        stop();
        scheduler.shutdownNow();
        ExecutorDrain.shutdownAndAwait(scheduler, CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS);
    }

    /** One cursor per leadership interval. Slow providers cannot starve later entries on a page. */
    static final class Scan {
        private Optional<ByteString> cursor = Optional.empty();

        Optional<ByteString> cursor() { return cursor; }

        void visit(StreamCheckpointClient.Page page, Runnable requireLive,
                java.util.function.Consumer<Current> visit) {
            for (var row : page.rows()) {
                requireLive.run();
                cursor = Optional.of(row.cursor());
                visit.accept(row);
            }
            cursor = page.next();
        }
    }

    private void discover(Scan scan) {
        try {
            var term = held.get();
            if (term.isEmpty()) return;
            var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
            var workflow = MetaCallDeadline.start(deadline, BUDGET);
            runtime.requireConfirmedReady(workflow);
            var holder = runtime.currentProcessFence();
            var page = runtime.streamDefinitions().checkpoints().discover(
                    holder, term.getAsLong(), scan.cursor(), deadline, workflow);
            scan.visit(page, workflow::requireLive, row -> {
                try {
                    enroll(row, holder, term.getAsLong(), page.expiresAt(), workflow);
                } catch (IOException | RuntimeException failure) {
                    // Provider exceptions may include connection properties.
                    LOG.warn("event=stream_checkpoint_refused checkpoint={} cause={}",
                            row.checkpoint(), failure.getClass().getSimpleName());
                }
            });
        } catch (IOException | RuntimeException failure) {
            LOG.warn("event=stream_discovery_failed cause={}", failure.getClass().getSimpleName());
        }
    }

    private void enroll(Current row, org.pangrova.protocol.meta.v1.CoordinatorProcessFence holder, long term,
            java.time.Instant deadline, MetaCallDeadline workflow) throws IOException {
        Runnable requireCurrent = () -> {
            workflow.requireLive();
            if (active == null || !holder.equals(runtime.currentProcessFence()) || held.get().orElse(0) != term) {
                throw new IllegalStateException("Maintenance holder changed");
            }
        };
        requireCurrent.run();
        var authority = runtime.streamDefinitions();
        var selection = authority.read(row.scope(), Optional.of(row.name()), deadline, workflow);
        if (selection.isEmpty()) return;
        var definition = selection.get(0);
        if (!row.checkpoint().equals(definition.checkpoint()) || row.epoch() != definition.epoch()
                || definition.suspended()) return;
        var state = MetaStreamDefinitions.readOriginal(row.scope(), definition, objects, workflow, requireCurrent);
        requireCurrent.run();
        try (var reader = sources.open(state)) {
            var observed = observe(reader, state.sourceProvider(), definition.enrollment(),
                    definition.progress(), requireCurrent);
            if (definition.enrollment().filter(observed::equals).isPresent()) return;
            requireCurrent.run();
            var intent = new StreamCheckpointClient.Selection(row.scope(), definition, observed,
                    runtime.sourceActor(deadline), holder, term);
            var result = authority.checkpoints().freeze(intent, deadline, workflow);
            if (!(result instanceof StreamCheckpointClient.Confirmed)) {
                LOG.warn("event=stream_enrollment_unconfirmed checkpoint={} outcome={}",
                        row.checkpoint(), result.getClass().getSimpleName());
            }
        }
    }

    static StreamEnrollment observe(CdcSourceReader reader, String provider, Optional<StreamEnrollment> prior,
            Optional<org.pangrova.protocol.meta.v1.StreamCommitProgress> progress, Runnable requireCurrent) {
        var source = SourceOffsets.observe(reader);
        var inventory = source.inventory();
        if (!provider.equals(inventory.provider()) || prior.filter(row -> !provider.equals(row.getProvider())
                || !inventory.incarnation().equals(row.getIncarnation())).isPresent()) {
            throw new IllegalStateException("CDC physical source changed");
        }
        var starts = new HashMap<TopicPartitionOffset, Long>();
        var offsets = new HashMap<TopicPartitionOffset, StreamInitialOffset>();
        prior.ifPresent(value -> value.getPartitionsList().forEach(row -> {
            var key = new TopicPartitionOffset(row.getTopic(), row.getPartition());
            starts.put(key, row.getNext());
            offsets.put(key, row);
        }));
        progress.ifPresent(value -> value.getPointsList().forEach(point -> {
            var key = new TopicPartitionOffset(point.getTopic(), point.getPartition());
            var initial = starts.replace(key, point.getNext());
            if (initial == null || initial > point.getNext()) {
                throw new IllegalStateException("Invalid CDC committed checkpoint");
            }
        }));
        var observation = JournaledCdcRuntime.selectInitialPositions(reader, source, starts, requireCurrent);
        observation.positions().forEach((key, position) -> {
            int origin = switch (position.origin()) {
                case EARLIEST -> 1;
                case LATEST -> 2;
                case GROUP_COMMITTED -> 3;
            };
            offsets.put(key, StreamInitialOffset.newBuilder().setTopic(key.topic()).setPartition(key.partition())
                    .setBegin(position.beginOffset()).setEnd(position.endOffset()).setOrigin(origin)
                    .setNext(position.nextOffset()).build());
            starts.put(key, position.nextOffset());
        });
        observation.source().requireCompleteCheckpoint(starts);
        var selected = prior.map(StreamEnrollment::toBuilder).orElseGet(StreamEnrollment::newBuilder)
                .setProvider(provider).setIncarnation(inventory.incarnation()).clearPartitions();
        inventory.partitions().forEach(p -> selected.addPartitions(
                offsets.get(new TopicPartitionOffset(p.topic(), p.partition()))));
        return selected.build();
    }
}
