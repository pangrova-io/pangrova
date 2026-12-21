package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.RecordedCompactionPlanningFactory;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Actual official SDK metadata owner for one original retained compaction run, before Worker issuance. */
@Internal
final class IcebergRetainedCompactionPlanning implements RecordedCompactionPlanningFactory.Lease {
    private final IcebergCompactionAdmission.PlanningSource source;
    private final IcebergRetainedFileIO io;
    private final IcebergCompactionMaintenance sdk;
    private Cursor traversal;
    private boolean closed;

    private IcebergRetainedCompactionPlanning(IcebergCompactionAdmission.PlanningSource source,
            IcebergRetainedFileIO io, IcebergCompactionMaintenance sdk) {
        this.source = source;
        this.io = io;
        this.sdk = sdk;
    }

    /** Actual frozen parent SDK policy; the installed format service owns this exact provider lifetime. */
    static IcebergRetainedCompactionPlanning openConfigured(IcebergCompactionAdmission.PlanningSource source,
            int windowBytes, int readStreams, Supplier<ObjectStoreAccessorProvider> stores) {
        return openConfigured(source, windowBytes, readStreams, stores, false);
    }

    static IcebergRetainedCompactionPlanning openConfigured(IcebergCompactionAdmission.PlanningSource source,
            int windowBytes, int readStreams, Supplier<ObjectStoreAccessorProvider> stores, boolean deleteAware) {
        source.requireActive().run();
        var parent = source.original().admission().parent();
        var plan = parent.plan();
        var location = IcebergReservedWritePlan.location(source.declaration(), plan.scope().tableRoot());
        if (!location.revisionScopeSha256().equals(plan.scope().namespaceId())) {
            throw new IllegalArgumentException("Iceberg planning differs from its original exact storage scope");
        }
        var io = IcebergRetainedFileIO.openPlanning(plan.scope().tableRoot(), location, stores.get(), source.members(),
                windowBytes, readStreams);
        try {
            var metadata = IcebergCompactionParent.readHeader(source.original().admission(), source.table(), io);
            var table = new BaseTable(new StaticTableOperations(metadata, io), plan.qualifiedTable());
            // The exact SDK metadata, not a caller-supplied group or table name, determines this physical route.
            boolean useDeleteAware = deleteAware && !table.sortOrder().isSorted()
                    && table.currentSnapshot() != null && table.currentSnapshot().deleteManifests(io).stream()
                            .anyMatch(manifest -> manifest.hasAddedFiles() || manifest.hasExistingFiles());
            var planner = useDeleteAware ? IcebergCompactionMaintenance.configuredRetainedDeleteAwarePlanning(table)
                    : IcebergCompactionMaintenance.configuredRetainedPlanning(table);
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
        if (traversal != null) throw new IllegalStateException("Iceberg planner already owns an original traversal");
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
        var cursor = new Cursor(original);
        traversal = cursor;
        return Optional.of(cursor);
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
                try {
                    original.close();
                } finally {
                    // The traversal is retired even when the SDK release fails: the lease owns the
                    // physical FileIO, so a failed join must not strand the planning authority.
                    released = true;
                    if (traversal == this) traversal = null;
                }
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
        var pending = traversal;
        closed = true;
        traversal = null;
        if (pending == null) {
            io.close();
            return;
        }
        // Releasing the retained FileIO invalidates the traversal, so the physical authority is retired
        // even when the host never joined it; the ordering violation is still reported to that host.
        var violation = new IllegalStateException(
                "Iceberg planner closed while its original traversal was unjoined");
        ResourceCloser.closeAll(violation, pending::close, io::close);
        throw violation;
    }
}
