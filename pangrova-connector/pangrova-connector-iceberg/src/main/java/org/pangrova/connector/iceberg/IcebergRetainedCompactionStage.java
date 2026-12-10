package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortResources;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.function.Supplier;

/** Original accepted Iceberg stage, with the exact admitted source and existing V306 physical owner. */
final class IcebergRetainedCompactionStage implements AutoCloseable {
    private final IcebergCompactionAdmission.StageSource source;
    private final IcebergReservedFileIO io;
    private final BaseTable table;
    private final IcebergCompactionMaintenance maintenance;
    private final IcebergCompactionMaintenance.SortedStage sorted;

    private IcebergRetainedCompactionStage(TaskRequest request, IcebergCompactionAdmission.StageSource source,
            IcebergReservedFileIO io, BaseTable table, boolean sortedStage, Runnable requireActive) {
        this.source = source;
        this.io = io;
        this.table = table;
        maintenance = IcebergCompactionMaintenance.configuredRetainedPlanning(table);
        sorted = sortedStage ? maintenance.openSortedStage(request, CompactionStageCodec.decodeTask(request),
                requireActive) : null;
    }

    /** The original stage host selected this exact scope; the SDK itself verifies the original group first. */
    static IcebergRetainedCompactionStage openOrdinary(TaskRequest request,
            IcebergCompactionAdmission.StageSource source,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, IcebergReservedFileIO.Limits limits,
            Runnable requireActive) {
        return open(request, source, stores, spool, limits, false, requireActive);
    }

    /** Explicit host Native owner only; the original immutable sort order is still verified by the SDK. */
    static IcebergRetainedCompactionStage openSorted(TaskRequest request,
            IcebergCompactionAdmission.StageSource source,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, IcebergReservedFileIO.Limits limits,
            Runnable requireActive) {
        return open(request, source, stores, spool, limits, true, requireActive);
    }

    private static IcebergRetainedCompactionStage open(TaskRequest request,
            IcebergCompactionAdmission.StageSource source,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, IcebergReservedFileIO.Limits limits,
            boolean sortedStage, Runnable requireActive) {
        Objects.requireNonNull(source);
        if (!source.request().matchesCanonicalBytes(request.toByteArray())) {
            throw new IllegalArgumentException("Iceberg stage requires its original canonical task");
        }
        requireActive.run();
        source.requireActive().run();
        var original = source.original().admission();
        var scope = original.parent().plan().scope();
        var location = IcebergReservedWritePlan.location(source.declaration(), scope.tableRoot());
        var attempt = source.request().attempt();
        TableMetadata metadata;
        IcebergCompactionAdmission.StageObjects access;
        // Only the original accepted metadata point is opened. The normal SDK's exact group codec supplies the
        // subsequent object membership request; the host independently binds those receipts to the V249 issuance.
        try (var header = IcebergRetainedFileIO.openPlanning(scope.tableRoot(), location, stores.get(), uri -> {
            if (!source.metadata().uri().equals(uri)) {
                throw new IllegalArgumentException("Iceberg stage metadata is outside the original accepted header");
            }
            return source.metadata();
        }, limits.windowBytes(), limits.readStreams())) {
            metadata = IcebergCompactionParent.readHeader(original, attempt.plan().table(), header);
            var selected = new BaseTable(new StaticTableOperations(metadata, header), original.parent().plan()
                    .qualifiedTable());
            if (selected.sortOrder().isSorted() != sortedStage) {
                throw new UnsupportedOperationException("Iceberg stage differs from its original execution owner");
            }
            var planning = IcebergCompactionMaintenance.configuredRetainedPlanning(selected);
            var required = planning.verifiedInputMembers(attempt);
            requireActive.run();
            source.requireActive().run();
            access = source.groups().open(required);
        }
        var io = IcebergReservedFileIO.openCompactionStage(request, access.objects(), scope, location, stores.get(),
                spool, limits, access.members());
        try {
            return new IcebergRetainedCompactionStage(request, source, io,
                    new BaseTable(new StaticTableOperations(metadata, io), original.parent().plan().qualifiedTable()),
                    sortedStage, () -> {
                        requireActive.run();
                        source.requireActive().run();
                    });
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, io);
            throw failure;
        }
    }

    /** The SDK joins its ordinary data writer before independently verified physical objects are reserved/submitted. */
    CompactionStage.Receipt execute(Runnable requireActive) {
        if (sorted != null) throw new IllegalStateException("Iceberg sorted stage requires Native resources");
        return execute(requireActive, null);
    }

    /** Native sort() joins successful work before the SDK input and outputs are closed and sealed. */
    CompactionStage.Receipt execute(Runnable requireActive, NativeSortResources resources) {
        if ((sorted == null) != (resources == null)) {
            throw new IllegalStateException("Iceberg physical stage differs from its selected resource owner");
        }
        Runnable checkpoint = () -> {
            requireActive.run();
            source.requireActive().run();
        };
        checkpoint.run();
        var sdk = sorted == null ? maintenance.stage(source.request().attempt(), checkpoint)
                : sorted.execute(resources, checkpoint);
        try {
            return io.sealCompactionOutputs(sdk, table.spec(), checkpoint);
        } catch (IOException failure) {
            throw new UncheckedIOException("Original Iceberg physical stage could not seal its SDK outputs", failure);
        }
    }

    void cancel() {
        if (sorted != null) sorted.cancel();
    }

    @Override
    public void close() {
        // The original Worker joins its Native child before releasing this stage.
        // Preserve the original SDK/physical owners if either joined close fails.
        if (sorted != null) sorted.close();
        io.close();
    }
}
