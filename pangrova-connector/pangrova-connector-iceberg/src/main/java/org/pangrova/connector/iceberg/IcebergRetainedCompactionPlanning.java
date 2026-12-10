package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.connector.iceberg.write.IcebergCompactionDataStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionGroupPlanner;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Actual official SDK metadata owner for one original retained compaction run, before Worker issuance. */
@Internal
public final class IcebergRetainedCompactionPlanning implements CompactionMaintenance, AutoCloseable {
    private final IcebergCompactionAdmission.PlanningSource source;
    private final IcebergRetainedFileIO io;
    private final IcebergCompactionMaintenance sdk;
    private boolean cursorOpen;
    private boolean closed;

    private IcebergRetainedCompactionPlanning(IcebergCompactionAdmission.PlanningSource source,
            IcebergRetainedFileIO io, IcebergCompactionMaintenance sdk) {
        this.source = source;
        this.io = io;
        this.sdk = sdk;
    }

    /** Opens actual original SDK metadata and uses the existing format-specific planner. */
    public static IcebergRetainedCompactionPlanning open(IcebergCompactionAdmission.PlanningSource source,
            Supplier<ObjectStoreAccessorProvider> stores, IcebergCompactionDataStage.Limits limits,
            IcebergCompactionGroupPlanner.Window window) {
        source.requireActive().run();
        var parent = source.original().admission().parent();
        var plan = parent.plan();
        var location = IcebergReservedWritePlan.location(source.declaration(), plan.scope().tableRoot());
        if (!location.revisionScopeSha256().equals(plan.scope().namespaceId())) {
            throw new IllegalArgumentException("Iceberg planning differs from its original exact storage scope");
        }
        var io = IcebergRetainedFileIO.openPlanning(plan.scope().tableRoot(), location, stores.get(), source.members(),
                IcebergExactInputFile.MAX_WINDOW_BYTES, 4);
        try {
            var metadata = IcebergPublicationMetadata.read(io, parent.metadataUri());
            if (metadata.formatVersion() != 2 || !IcebergTableIdentity.of(metadata).equals(source.table())
                    || !metadata.metadataFileLocation().equals(parent.metadataUri())
                    || metadata.currentSnapshot() == null
                    || metadata.currentSnapshot().snapshotId() != parent.snapshot()
                    || metadata.currentSnapshot().sequenceNumber() != parent.sequence()
                    || !IcebergTableIdentity.currentVersion(metadata).token()
                            .equals(source.original().admission().run().versionBefore())) {
                throw new IllegalStateException("Iceberg planning metadata differs from its original accepted parent");
            }
            var table = new BaseTable(new StaticTableOperations(metadata, io), plan.qualifiedTable());
            var planner = table.sortOrder().isSorted()
                    ? IcebergCompactionMaintenance.forSortedWorker(() -> table, limits, window, () -> {})
                    : new IcebergCompactionMaintenance(() -> table, limits, window, () -> {});
            return new IcebergRetainedCompactionPlanning(source, io, planner);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, io);
            throw failure;
        }
    }

    private void requireOriginal(ConnectorMaintenanceRun run, TableIdentity table, CompactionPlan.Budget budget) {
        if (closed || !source.original().admission().run().equals(run) || !source.table().equals(table)
                || !source.budget().equals(budget)) {
            throw new IllegalArgumentException("Iceberg planning differs from its admitted run and budget");
        }
        source.requireActive().run();
    }

    private void requireOriginal(CompactionPlan plan) {
        requireOriginal(plan.run(), plan.table(), plan.budget());
        if (!source.original().admission().run().versionBefore().equals(plan.source().token())) {
            throw new IllegalArgumentException("Iceberg planning differs from its original source version");
        }
    }

    private void requireNoCursor() {
        if (cursorOpen) throw new IllegalStateException("Iceberg planner already owns an original traversal");
    }

    @Override
    public synchronized CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity table,
            CompactionPlan.Budget budget, Runnable requireAuthority) {
        requireNoCursor();
        requireOriginal(run, table, budget);
        return sdk.plan(run, table, budget, requireAuthority);
    }

    @Override
    public synchronized CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
        requireNoCursor();
        requireOriginal(cursor.plan());
        var result = sdk.nextPage(cursor, requireAuthority);
        source.requireActive().run();
        return result;
    }

    @Override
    public synchronized Optional<PlanPageCursor> openPlanCursor(CompactionPlan plan, Runnable requireAuthority) {
        requireNoCursor();
        requireOriginal(plan);
        var original = sdk.openPlanCursor(plan, requireAuthority).orElseThrow();
        cursorOpen = true;
        return Optional.of(new Cursor(original));
    }

    private final class Cursor implements PlanPageCursor {
        private final PlanPageCursor original;
        private boolean released;

        private Cursor(PlanPageCursor original) { this.original = Objects.requireNonNull(original); }

        @Override
        public CompactionPlanPage next(Runnable requireAuthority) {
            synchronized (IcebergRetainedCompactionPlanning.this) {
                if (released || closed) throw new IllegalStateException("Iceberg planning cursor is closed");
                source.requireActive().run();
                var result = original.next(requireAuthority);
                source.requireActive().run();
                return result;
            }
        }

        @Override
        public void close() {
            synchronized (IcebergRetainedCompactionPlanning.this) {
                if (released) return;
                original.close();
                released = true;
                cursorOpen = false;
            }
        }
    }

    @Override
    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
        throw new UnsupportedOperationException("Iceberg retained planning has no physical Worker stage authority");
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        requireNoCursor();
        io.close();
        closed = true;
    }
}
