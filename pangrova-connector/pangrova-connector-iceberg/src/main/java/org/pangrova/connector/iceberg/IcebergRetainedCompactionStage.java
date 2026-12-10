package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.function.Supplier;

/** Original accepted Iceberg ordinary stage, with the exact admitted source and existing V306 physical owner. */
final class IcebergRetainedCompactionStage implements AutoCloseable {
    private final IcebergCompactionAdmission.StageSource source;
    private final IcebergReservedFileIO io;
    private final BaseTable table;
    private final IcebergCompactionMaintenance maintenance;

    private IcebergRetainedCompactionStage(IcebergCompactionAdmission.StageSource source, IcebergReservedFileIO io,
            BaseTable table) {
        this.source = source;
        this.io = io;
        this.table = table;
        maintenance = IcebergCompactionMaintenance.configuredRetainedPlanning(table);
    }

    /** The original stage host selected this exact scope; the SDK itself verifies the original group first. */
    static IcebergRetainedCompactionStage openOrdinary(TaskRequest request,
            IcebergCompactionAdmission.StageSource source,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, IcebergReservedFileIO.Limits limits,
            Runnable requireActive) {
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
            if (selected.sortOrder().isSorted()) {
                throw new UnsupportedOperationException("Sorted Iceberg stage requires its original Native owner");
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
            return new IcebergRetainedCompactionStage(source, io,
                    new BaseTable(new StaticTableOperations(metadata, io), original.parent().plan().qualifiedTable()));
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, io);
            throw failure;
        }
    }

    /** The SDK joins its ordinary data writer before independently verified physical objects are reserved/submitted. */
    CompactionStage.Receipt execute(Runnable requireActive) {
        Runnable checkpoint = () -> {
            requireActive.run();
            source.requireActive().run();
        };
        checkpoint.run();
        var sdk = maintenance.stage(source.request().attempt(), checkpoint);
        try {
            return io.sealCompactionOutputs(sdk, table.spec(), checkpoint);
        } catch (IOException failure) {
            throw new UncheckedIOException("Original Iceberg physical stage could not seal its SDK outputs", failure);
        }
    }

    @Override
    public void close() { io.close(); }
}
