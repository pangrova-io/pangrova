package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.streaming.CdcTaskPlanner.SourceOffsets;
import org.pangrova.coordinator.streaming.MetaCdcPartitionVector;
import org.pangrova.metastore.api.MetadataPage;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.MetadataPageRequest;
import org.pangrova.metastore.client.StreamCheckpointClient.Current;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.streaming.coordinator.CommittedWatermarkProjection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** A maintenance term discovers and freezes the source before submitting an exact CDC window. */
final class MetaStreamDiscovery implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(MetaStreamDiscovery.class);
    private static final Duration INTERVAL = Duration.ofSeconds(10);
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;
    private final Supplier<OptionalLong> held;
    private final MetaSourceObjects objects;
    private final CdcSourceRegistry sources;
    private final MetaCdcWork work;
    private final ScheduledExecutorService scheduler;
    private final MetaStreamWatermarks watermarks =
            new MetaStreamWatermarks(new CommittedWatermarkProjection());
    private volatile Scan active;
    private ScheduledFuture<?> task;

    MetaStreamDiscovery(CoordinatorMetaRuntime runtime, Supplier<OptionalLong> held, MetaSourceObjects objects,
            MetaCdcWork work) {
        this.work = java.util.Objects.requireNonNull(work);
        this.runtime = runtime;
        this.held = held;
        this.objects = objects;
        sources = CdcSourceRegistry.discover(getClass().getClassLoader());
        scheduler = ManagedExecutorFactory.newSingleThreadScheduledExecutor("stream-discovery");
    }

    synchronized void start() {
        if (active != null) throw new IllegalStateException("Stream discovery already active");
        var scan = new Scan();
        active = scan;
        try {
            task = scheduler.scheduleWithFixedDelay(
                    () -> ExecutorDrain.runOwned(scheduler, () -> discover(scan)),
                    0, INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
        } catch (RuntimeException failed) {
            active = null;
            throw failed;
        }
    }

    synchronized void stop() {
        active = null;
        if (task != null) task.cancel(false);
        task = null;
        watermarks.reset();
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
        private long term;

        void requireActive(Scan current) {
            if (this != current) throw new IllegalStateException("Stream discovery interval ended");
        }

        boolean begin(long current) {
            if (current <= 0) throw new IllegalArgumentException("Invalid maintenance term");
            if (term == current) return false;
            term = current;
            cursor = Optional.empty();
            return true;
        }

        Optional<ByteString> cursor() { return cursor; }

        void visit(MetadataPage<Current, ByteString> page, Runnable requireLive,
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
            if (scan != active) return;
            var term = held.get();
            if (term.isEmpty()) return;
            long selectedTerm = term.getAsLong();
            if (scan.begin(selectedTerm)) watermarks.reset();
            try {
                var recoveryHolder = runtime.currentProcessFence();
                work.scheduled().resolveOne(guard(scan, recoveryHolder, selectedTerm));
            } catch (RuntimeException failure) {
                LOG.warn("event=stream_terminal_unconfirmed cause={}", failure.getClass().getSimpleName());
            }
            var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
            var workflow = MetaCallDeadline.start(deadline, BUDGET);
            runtime.requireConfirmedReady(workflow);
            var holder = runtime.currentProcessFence();
            var page = runtime.metadataScope().readPage(
                    MetadataPageRequest.runningStreams(StreamState.RUNNING_PAGE_SCHEMA,
                            holder, selectedTerm, scan.cursor()),
                    deadline, workflow);
            scan.visit(page, () -> {
                scan.requireActive(active);
                workflow.requireLive();
            }, row -> {
                try {
                    enroll(scan, row, holder, selectedTerm, page.expiresAt(), workflow);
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

    /** A page only nominates a checkpoint. Re-read its exact epoch before opening the source. */
    static Optional<Definition> running(Current candidate,
            List<Definition> selected) {
        if (selected.size() > 1) throw new SecurityException("Ambiguous CDC stream name");
        return selected.stream().filter(row -> candidate.name().equals(row.name())
                && candidate.checkpoint().equals(row.checkpoint())
                && candidate.epoch() == row.epoch() && !row.suspended()).findFirst();
    }

    private Runnable guard(Scan scan, org.pangrova.protocol.meta.v1.CoordinatorProcessFence holder, long term) {
        return () -> {
            scan.requireActive(active);
            if (!holder.equals(runtime.currentProcessFence()) || held.get().orElse(0) != term) {
                throw new IllegalStateException("Maintenance holder changed");
            }
        };
    }

    private void enroll(Scan scan, Current row, org.pangrova.protocol.meta.v1.CoordinatorProcessFence holder,
            long term, java.time.Instant deadline, MetaCallDeadline workflow) throws IOException {
        Runnable currentTerm = guard(scan, holder, term);
        Runnable requireCurrent = () -> {
            workflow.requireLive();
            currentTerm.run();
        };
        requireCurrent.run();
        var metadata = runtime.metadataScope();
        var selection = metadata.readList(
                MetadataListRequest.streamDefinitions(StreamState.READ_SCHEMA, row.scope(), Optional.of(row.name())),
                deadline, workflow);
        var running = running(row, selection);
        if (running.isEmpty()) return;
        var definition = running.orElseThrow();
        var state = MetaStreamDefinitions.readOriginal(row.scope(), definition, objects, workflow, requireCurrent);
        var checkpoints = new MetaStreamCheckpoints(runtime, row.scope(), definition, holder,
                term, deadline, workflow, requireCurrent);
        if (definition.enrollment().filter(StreamEnrollment::hasWatermark).isPresent()) {
            checkpoints.observeWatermark(state).ifPresent(observed ->
                    watermarks.consume(observed.definition(), state, observed.snapshot(), requireCurrent));
        }
        var prior = checkpoints.requireHead(definition);
        requireCurrent.run();
        try (var reader = sources.open(state)) {
            var observed = select(reader, state.sourceProvider(), definition.enrollment(),
                    definition.progress(), requireCurrent);
            var selected = checkpoints.freeze(definition, observed.enrollment());
            requireCurrent.run();
            work.run(state, selected, checkpoints, prior, observed.source(), reader, currentTerm);
        }
    }

    static StreamEnrollment observe(CdcSourceReader reader, String provider, Optional<StreamEnrollment> prior,
            Optional<org.pangrova.protocol.meta.v1.StreamCommitProgress> progress, Runnable requireCurrent) {
        return select(reader, provider, prior, progress, requireCurrent).enrollment();
    }

    record InitialPositions(SourceOffsets source,
                            Map<TopicPartitionOffset, CdcInitialPosition> positions) {}

    static InitialPositions selectInitialPositions(CdcSourceReader reader, SourceOffsets observed,
            Map<TopicPartitionOffset, Long> starts, Runnable requireCurrent) {
        var uninitialized = observed.uninitialized(starts);
        Map<TopicPartitionOffset, CdcInitialPosition> positions = Map.of();
        if (!uninitialized.isEmpty()) {
            requireCurrent.run();
            positions = reader.initialPositions(uninitialized);
            if (!uninitialized.equals(positions.keySet())) {
                throw new IllegalStateException("CDC initial positions differ from uninitialized partitions");
            }
            // Initial selection and the current bounds must describe the same observed source.
            var refreshed = SourceOffsets.observe(reader);
            if (!observed.sameMembership(refreshed)) {
                throw new IllegalStateException("CDC source changed during initial position observation");
            }
            var candidate = new HashMap<>(starts);
            positions.forEach((partition, position) -> candidate.put(partition, position.nextOffset()));
            refreshed.requireCompleteCheckpoint(candidate);
            observed = refreshed;
        }
        requireCurrent.run();
        return new InitialPositions(observed, Map.copyOf(positions));
    }

    private record Observation(SourceOffsets source, StreamEnrollment enrollment) {}

    private static Observation select(CdcSourceReader reader, String provider, Optional<StreamEnrollment> prior,
            Optional<org.pangrova.protocol.meta.v1.StreamCommitProgress> progress, Runnable requireCurrent) {
        var source = SourceOffsets.observe(reader);
        var inventory = source.inventory();
        var vector = MetaCdcPartitionVector.forObservedSource(provider, inventory, prior, progress);
        var starts = new HashMap<>(vector.checkpoint().nextOffsets());
        var observation = selectInitialPositions(reader, source, starts, requireCurrent);
        observation.positions().forEach((key, position) -> starts.put(key, position.nextOffset()));
        observation.source().requireCompleteCheckpoint(starts);
        return new Observation(observation.source(),
                enrollment(observation.source().inventory(), prior, vector, observation.positions()));
    }

    static StreamEnrollment enrollment(CdcSourceInventory inventory, Optional<StreamEnrollment> prior,
            MetaCdcPartitionVector vector, Map<TopicPartitionOffset, CdcInitialPosition> positions) {
        var offsets = new HashMap<>(vector.originalRows());
        positions.forEach((key, position) -> {
            if (offsets.containsKey(key)) throw new IllegalStateException("CDC initial position already frozen");
            int origin = switch (position.origin()) {
                case EARLIEST -> 1;
                case LATEST -> 2;
                case GROUP_COMMITTED -> 3;
            };
            offsets.put(key, StreamInitialOffset.newBuilder().setTopic(key.topic()).setPartition(key.partition())
                    .setBegin(position.beginOffset()).setEnd(position.endOffset()).setOrigin(origin)
                    .setNext(position.nextOffset()).build());
        });
        if (offsets.size() != inventory.partitions().size()) {
            throw new IllegalStateException("CDC enrollment does not cover the observed source");
        }
        var selected = prior.map(StreamEnrollment::toBuilder).orElseGet(StreamEnrollment::newBuilder)
                .setProvider(inventory.provider()).setIncarnation(inventory.incarnation()).clearPartitions();
        for (var partition : inventory.partitions()) {
            var offset = offsets.get(new TopicPartitionOffset(partition.topic(), partition.partition()));
            if (offset == null) throw new IllegalStateException("Missing CDC partition position");
            selected.addPartitions(offset);
        }
        return selected.build();
    }
}
