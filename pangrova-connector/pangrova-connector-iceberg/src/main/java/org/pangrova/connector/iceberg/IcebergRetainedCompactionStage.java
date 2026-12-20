package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortResources;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/** Original accepted Iceberg stage, with the exact admitted source and existing V306 physical owner. */
final class IcebergRetainedCompactionStage implements AutoCloseable {
    private final IcebergCompactionAdmission.StageSource source;
    private final IcebergReservedFileIO io;
    private final BaseTable table;
    private final IcebergCompactionMaintenance maintenance;
    private final IcebergCompactionMaintenance.SortedStage sorted;
    private final IcebergCompactionMaintenance.VerifiedInput groupRead;
    private final long groupReadLimit;

    private IcebergRetainedCompactionStage(TaskRequest request, IcebergCompactionAdmission.StageSource source,
            IcebergReservedFileIO io, BaseTable table, boolean sortedStage, boolean deleteAware, Runnable requireActive,
            IcebergCompactionMaintenance.VerifiedInput groupRead) {
        this.source = source;
        this.io = io;
        this.table = table;
        this.groupRead = groupRead;
        this.groupReadLimit = deleteAware ? groupReadLimit(request, source, groupRead) : 0L;
        maintenance = deleteAware ? IcebergCompactionMaintenance.configuredRetainedDeleteAwarePlanning(table)
                : IcebergCompactionMaintenance.configuredRetainedPlanning(table);
        sorted = sortedStage ? maintenance.openSortedStage(request, CompactionStageCodec.decodeTask(request),
                requireActive) : null;
    }

    /** The original stage host selected this exact scope; the SDK itself verifies the original group first. */
    static IcebergRetainedCompactionStage openOrdinary(TaskRequest request,
            IcebergCompactionAdmission.StageSource source,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, IcebergReservedFileIO.Limits limits,
            Runnable requireActive) {
        return open(request, source, stores, spool, limits, false, false, requireActive);
    }

    /** The independently installed delete-aware role uses the unchanged original V3 proof and physical grant. */
    static IcebergRetainedCompactionStage openDeleteAware(TaskRequest request,
            IcebergCompactionAdmission.StageSource source,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, IcebergReservedFileIO.Limits limits,
            Runnable requireActive) {
        return open(request, source, stores, spool, limits, false, true, requireActive);
    }

    /** Explicit host Native owner only; the original immutable sort order is still verified by the SDK. */
    static IcebergRetainedCompactionStage openSorted(TaskRequest request,
            IcebergCompactionAdmission.StageSource source,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, IcebergReservedFileIO.Limits limits,
            Runnable requireActive) {
        return open(request, source, stores, spool, limits, true, false, requireActive);
    }

    private static IcebergRetainedCompactionStage open(TaskRequest request,
            IcebergCompactionAdmission.StageSource source,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, IcebergReservedFileIO.Limits limits,
            boolean sortedStage, boolean deleteAware, Runnable requireActive) {
        Objects.requireNonNull(source);
        if (!source.request().matchesCanonicalBytes(request.toByteArray())) {
            throw new IllegalArgumentException("Iceberg stage requires its original canonical task");
        }
        requireActive.run();
        source.requireActive().run();
        var original = IcebergCompactionPlanningFormat.StageHeader.of(source);
        var scope = original.original().admission().parent().plan().scope();
        var location = IcebergReservedWritePlan.location(source.declaration(), scope.tableRoot());
        var group = readGroup(original, stores, limits.windowBytes(), limits.readStreams(),
                sortedStage, deleteAware, () -> {
                    requireActive.run();
                    source.requireActive().run();
                }, requireActive);
        if (deleteAware) {
            requireDeleteHeapReservation(request, source.request().attempt().group().workingSetBytes(),
                    limits.windowBytes(), limits.readStreams(), group.input().deletePayloadBytes());
        }
        var access = source.groups().open(group.input().members());
        var io = IcebergReservedFileIO.openCompactionStage(request, access.objects(), scope, location, stores.get(),
                spool, limits, access.members(), requireActive);
        try {
            return new IcebergRetainedCompactionStage(request, source, io,
                    new BaseTable(new StaticTableOperations(group.metadata(), io), original.original().admission()
                            .parent().plan().qualifiedTable()),
                    sortedStage, deleteAware, () -> {
                        requireActive.run();
                        source.requireActive().run();
                    }, group.input());
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, io);
            throw failure;
        }
    }

    /** The SDK joins its ordinary data writer before independently verified physical objects are reserved/submitted. */
    /** The exact format-owned group is derived from original task bytes, never selected by a remote peer. */
    record VerifiedGroup(TableMetadata metadata, IcebergCompactionMaintenance.VerifiedInput input) {
        List<CatalogObjectMembership.Required> members() { return input.members(); }
    }

    static VerifiedGroup readGroup(IcebergCompactionPlanningFormat.StageHeader source,
            Supplier<ObjectStoreAccessorProvider> stores, int windowBytes, int readStreams, boolean sorted,
            Runnable requireActive) {
        return readGroup(source, stores, windowBytes, readStreams, sorted, false, requireActive);
    }

    static VerifiedGroup readGroup(IcebergCompactionPlanningFormat.StageHeader source,
            Supplier<ObjectStoreAccessorProvider> stores, int windowBytes, int readStreams, boolean sorted,
            boolean deleteAware, Runnable requireActive) {
        return readGroup(source, stores, windowBytes, readStreams, sorted, deleteAware, requireActive, () -> {});
    }

    private static VerifiedGroup readGroup(IcebergCompactionPlanningFormat.StageHeader source,
            Supplier<ObjectStoreAccessorProvider> stores, int windowBytes, int readStreams, boolean sorted,
            boolean deleteAware, Runnable requireActive, Runnable readCheckpoint) {
        requireActive.run();
        var original = source.original().admission();
        var scope = original.parent().plan().scope();
        var location = IcebergReservedWritePlan.location(source.declaration(), scope.tableRoot());
        var attempt = source.request().attempt();
        if (deleteAware != IcebergCompactionAdmission.isDeleteAwareReference(attempt.group())
                || deleteAware && sorted) {
            throw new IllegalArgumentException("Iceberg group differs from its independently selected role");
        }
        try (var header = IcebergRetainedFileIO.openPlanning(scope.tableRoot(), location, stores.get(), uri -> {
            if (!source.metadata().uri().equals(uri)) {
                throw new IllegalArgumentException("Iceberg stage metadata is outside the original accepted header");
            }
            return source.metadata();
        }, windowBytes, readStreams, readCheckpoint)) {
            var metadata = IcebergCompactionParent.readHeader(original, attempt.plan().table(), header);
            var selected = new BaseTable(new StaticTableOperations(metadata, header),
                    original.parent().plan().qualifiedTable());
            if (selected.sortOrder().isSorted() != sorted) {
                throw new UnsupportedOperationException("Iceberg stage differs from its original execution owner");
            }
            var planning = deleteAware ? IcebergCompactionMaintenance.configuredRetainedDeleteAwarePlanning(selected)
                    : IcebergCompactionMaintenance.configuredRetainedPlanning(selected);
            var members = planning.verifiedInput(attempt);
            requireActive.run();
            return new VerifiedGroup(metadata, members);
        }
    }

    /** All known simultaneously live components must fit the same original Worker grant before SDK loading. */
    static void requireDeleteHeapReservation(TaskRequest request, long baseBytes, int windowBytes, int readStreams,
            long deletePayloadBytes) {
        if (baseBytes <= 0 || windowBytes <= 0 || readStreams <= 0 || deletePayloadBytes < 0) {
            throw new IllegalArgumentException("Invalid original Iceberg heap components");
        }
        long scanBytes = Math.multiplyExact((long) windowBytes, readStreams);
        long reserved = Math.addExact(Math.addExact(baseBytes, scanBytes), deletePayloadBytes);
        if (reserved > request.getResourceGrant().getJvmHeapBytes()) {
            throw new IllegalArgumentException(
                    "Iceberg delete payload and scan windows exceed the original Worker heap");
        }
    }

    /** Reserve the original physical header and independent output readback before charging actual group ranges. */
    private static long groupReadLimit(TaskRequest request, IcebergCompactionAdmission.StageSource source,
            IcebergCompactionMaintenance.VerifiedInput input) {
        long grant = request.getResourceGrant().getObjectStoreReadBytes();
        long reserved = Math.addExact(source.metadata().bytes(),
                source.request().attempt().plan().budget().maxOutputBytesPerGroup());
        if (grant <= reserved || grant - reserved < source.request().attempt().group().inputBytes()) {
            throw new IllegalArgumentException("Delete-aware ranges exceed the original Worker read allocation");
        }
        return Math.min(input.maxReadBytes(), grant - reserved);
    }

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
        CompactionStage.Receipt sdk;
        if (IcebergCompactionAdmission.isDeleteAwareReference(source.request().attempt().group())) {
            try (var reads = io.openGroupRead(groupRead.members(), groupReadLimit, checkpoint)) {
                sdk = maintenance.stage(source.request().attempt(), checkpoint);
            }
        } else {
            sdk = sorted == null ? maintenance.stage(source.request().attempt(), checkpoint)
                    : sorted.execute(resources, checkpoint);
        }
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
