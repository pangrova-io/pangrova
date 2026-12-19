package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.enums.ConnectorFormat;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionStageExchange;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiFunction;

/** Coordinator-owned original Lance stage exchange. No Worker receives the catalog or publication authority. */
@Internal
public final class LanceWorkerStageOperations implements AutoCloseable {
    private static final int ENTRY_OVERHEAD_BYTES = 4096;

    private record Key(IssuedCompactionStages.Peer peer, CompactionStageLocator locator) {}

    private record Opened(LanceCompactionAuthority.Stage stage, int bytes) {}

    private final IssuedCompactionStages issued;
    private final BiFunction<SourceCatalogDeployment, String, ManagedSourceCatalog> catalogs;
    private final Cache<Key, Opened> open = Caffeine.newBuilder().maximumWeight(16L * 1024 * 1024)
            .weigher((Key key, Opened value) -> value.bytes()).expireAfterAccess(Duration.ofMinutes(1)).build();
    private final ReentrantReadWriteLock lifetime = new ReentrantReadWriteLock(true);
    private boolean closed;

    public LanceWorkerStageOperations(IssuedCompactionStages issued,
            BiFunction<SourceCatalogDeployment, String, ManagedSourceCatalog> catalogs) {
        this.issued = Objects.requireNonNull(issued);
        this.catalogs = Objects.requireNonNull(catalogs);
    }

    /** Revalidates the authenticated Worker and durable task issuance before any stage operation. */
    public CompactionStageFrames.Frame execute(IssuedCompactionStages.Peer peer, LanceCompactionStageExchange.Call call)
            throws IOException {
        var lock = lifetime.readLock();
        lock.lock();
        try {
            if (closed) throw new IllegalStateException("Lance stage control is closed");
            var task = issued.reopen(peer, call.ref());
            var original = CompactionStageRequest.admitted(task);
            var plan = original.attempt().plan();
            if (!ConnectorFormat.LANCE.formatName().equals(plan.table().format())) {
                throw new IllegalArgumentException("Original task does not belong to the installed Lance stage");
            }
            org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(plan.table().location());
            var key = new Key(peer, call.ref());
            var stage = open.get(key, ignored -> stage(original, task.getSerializedSize()));
            stage.stage().objects().requireActive();
            Object result = switch (call.operation()) {
                case OPEN -> LanceCompactionStageExchange.Source.from(call.ref(), stage.stage().source());
                case ACTIVE -> true;
                default -> apply(stage.stage().objects(), call);
            };
            return CompactionStageFrames.encode(result, CompactionStageFrames.MAX_REPLY_BYTES);
        } finally {
            lock.unlock();
        }
    }

    private Opened stage(CompactionStageRequest original, int requestBytes) {
        var catalog = catalogs.apply(original.deployment(), original.key().tenant());
        if (!(catalog instanceof LanceCompactionAuthority.Provider provider)) {
            throw new IllegalStateException("The original Lance stage catalog is not installed");
        }
        var authority = provider.lanceCompactionAuthority();
        var plan = original.attempt().plan();
        var source = LanceCompactionAuthority.usesOss(plan.table())
                ? authority.reopenOriginalOssMaintenanceSource(new LanceCompactionAuthority.OssMaintenanceSource(
                        original.key(), plan.table(), plan.source().token())).snapshot()
                : catalog.snapshot(catalog.load(original.key()).orElseThrow());
        var admission = new LanceCompactionAuthority.Admission(original.principal(), original.attempt().plan(), source);
        var stage = Objects.requireNonNull(authority.openStage(admission, original));
        int bytes = Math.addExact(ENTRY_OVERHEAD_BYTES, Math.addExact(requestBytes, stage.source().accepted()
                .getSerializedSize()));
        for (var receipt : stage.source().orderedReceipts()) {
            bytes = Math.addExact(bytes, receipt.getSerializedSize());
        }
        return new Opened(stage, bytes);
    }

    private static Object apply(MaintenanceStageObjectAuthority.Session objects, LanceCompactionStageExchange.Call call)
            throws IOException {
        var data = call.value();
        return switch (call.operation()) {
            case RESERVE -> objects.reserveAll(List.of(CompactionStageFrames.read(data,
                    MaintenanceStageObjectAuthority.Output[].class))).stream()
                    .map(LanceCompactionStageExchange.SlotState::of).toList();
            case START -> {
                objects.start(CompactionStageFrames.read(data, MaintenanceStageObjectAuthority.Slot.class));
                yield true;
            }
            case ACKNOWLEDGE -> {
                var ack = CompactionStageFrames.read(data, LanceCompactionStageExchange.Acknowledged.class);
                objects.acknowledge(ack.slot(), ack.revision());
                yield true;
            }
            case OBSERVED -> objects.acknowledged(CompactionStageFrames.read(data,
                    MaintenanceStageObjectAuthority.Slot.class));
            case CONFIRM -> {
                var confirm = CompactionStageFrames.read(data, LanceCompactionStageExchange.Confirmed.class);
                yield objects.confirm(confirm.slot(), confirm.revision(), confirm.sha256());
            }
            case VERIFIED -> objects.verifiedOutputs();
            case OPEN, ACTIVE -> throw new IllegalStateException("Stage metadata does not need an output operation");
        };
    }

    @Override public void close() {
        var lock = lifetime.writeLock();
        lock.lock();
        try {
            closed = true;
            open.invalidateAll();
            open.cleanUp();
        } finally {
            lock.unlock();
        }
    }
}
