package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.enums.ConnectorFormat;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergStageExchange;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiFunction;
import java.util.function.Function;

/** Executes only ordinary Iceberg operations for a live original issuance and its independently registered peer. */
@Internal
public final class IcebergWorkerStageOperations implements AutoCloseable {
    private static final int ENTRY_OVERHEAD_BYTES = 4096;

    private record Key(IssuedCompactionStages.Peer worker, CompactionStageLocator original) {}

    private record Opened(IcebergCompactionAdmission.StageObjects group, int bytes) {}

    private final IssuedCompactionStages issued;
    private final BiFunction<SourceCatalogDeployment, String, IcebergCompactionAdmission.WorkerAccess> stages;
    private final Function<IcebergCompactionAdmission.StageSource, IcebergCompactionAdmission.StageObjects> groups;
    private final Cache<Key, Opened> cache = Caffeine.newBuilder().maximumWeight(16L * 1024 * 1024)
            .weigher((Key key, Opened value) -> value.bytes()).expireAfterAccess(Duration.ofMinutes(1)).build();
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);
    private boolean closed;

    /** The installed format owner selects the original SDK group, never the request body. */
    public IcebergWorkerStageOperations(IssuedCompactionStages issued,
            BiFunction<SourceCatalogDeployment, String, IcebergCompactionAdmission.WorkerAccess> stages,
            Function<IcebergCompactionAdmission.StageSource, IcebergCompactionAdmission.StageObjects> groups) {
        this.issued = Objects.requireNonNull(issued);
        this.stages = Objects.requireNonNull(stages);
        this.groups = Objects.requireNonNull(groups);
    }

    /** Handles one bounded original-task command. Every operation rechecks its live durable owner. */
    public CompactionStageFrames.Frame execute(IssuedCompactionStages.Peer worker, IcebergStageExchange.Call call)
            throws IOException {
        var lock = lifecycle.readLock();
        lock.lock();
        try {
            if (closed) throw new IllegalStateException("Iceberg stage control is closed");
            var task = issued.reopen(worker, call.ref());
            var original = CompactionStageRequest.admitted(task);
            if (!ConnectorFormat.ICEBERG.formatName().equals(original.attempt().plan().table().format())) {
                throw new IllegalArgumentException("Original task does not belong to the Iceberg stage role");
            }
            var access = stages.apply(original.deployment(), original.key().tenant());
            var source = access.openIssuedStage(original);
            source.requireActive().run();
            Object result = switch (call.operation()) {
                case OPEN -> new IcebergStageExchange.Source(source.original(), source.metadata());
                case ACTIVE -> true;
                default -> apply(group(new Key(worker, call.ref()), source, task.getSerializedSize()), call);
            };
            return CompactionStageFrames.encode(result, CompactionStageFrames.MAX_REPLY_BYTES);
        } finally {
            lock.unlock();
        }
    }

    private IcebergCompactionAdmission.StageObjects group(Key key, IcebergCompactionAdmission.StageSource source,
            int requestBytes) throws IOException {
        var found = cache.getIfPresent(key);
        if (found == null) {
            var fresh = Objects.requireNonNull(groups.apply(source));
            var weight = CompactionStageFrames.encode(fresh.members(), CompactionStageFrames.MAX_REPLY_BYTES).size();
            found = new Opened(fresh, Math.addExact(ENTRY_OVERHEAD_BYTES, Math.addExact(weight, requestBytes)));
            cache.put(key, found);
        }
        found.group().objects().requireActive();
        return found.group();
    }

    private static Object apply(IcebergCompactionAdmission.StageObjects group, IcebergStageExchange.Call call)
            throws IOException {
        var objects = group.objects();
        var data = call.value();
        return switch (call.operation()) {
            case GROUP -> group.members().values();
            case RESERVE -> objects.reserveAll(List.of(CompactionStageFrames.read(data,
                    MaintenanceStageObjectAuthority.Output[].class))).stream()
                    .map(IcebergStageExchange.SlotState::of).toList();
            case START -> {
                objects.start(CompactionStageFrames.read(data, MaintenanceStageObjectAuthority.Slot.class));
                yield true;
            }
            case ACKNOWLEDGE -> {
                var ack = CompactionStageFrames.read(data, IcebergStageExchange.Acknowledged.class);
                objects.acknowledge(ack.slot(), ack.revision());
                yield true;
            }
            case OBSERVED -> objects.acknowledged(CompactionStageFrames.read(data,
                    MaintenanceStageObjectAuthority.Slot.class));
            case CONFIRM -> {
                var complete = CompactionStageFrames.read(data, IcebergStageExchange.Confirmed.class);
                yield objects.confirm(complete.slot(), complete.revision(), complete.sha256());
            }
            case VERIFIED -> objects.verifiedOutputs();
            case OPEN, ACTIVE -> throw new IllegalStateException("Stage metadata does not need an output session");
        };
    }

    @Override
    public void close() {
        var lock = lifecycle.writeLock();
        lock.lock();
        try {
            closed = true;
            cache.invalidateAll();
            cache.cleanUp();
        } finally {
            lock.unlock();
        }
    }
}
