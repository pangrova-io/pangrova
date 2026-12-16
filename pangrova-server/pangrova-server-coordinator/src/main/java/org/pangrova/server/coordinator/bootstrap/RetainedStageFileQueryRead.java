package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.file.importing.RetainedStageFileIssuer;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.protocol.stage.RetainedStageFileWindow;
import org.pangrova.query.api.session.QuerySession;

import java.util.List;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Private query host for exact managed FILE windows, only composed by an independent release. */
final class RetainedStageFileQueryRead {
    private final RetainedStageFileIssuer issuer;
    private final RetainedStageFileIssuer.Installed installed;
    private final RetainedStageFileRuns runs;
    private final Supplier<List<WorkerInfo>> workers;
    private final LongSupplier controlEpoch;
    private final QueryDispatcher permissions;
    private final RemoteTaskDispatcher tasks;

    RetainedStageFileQueryRead(RetainedStageFileIssuer issuer, RetainedStageFileIssuer.Installed installed,
            RetainedStageFileRuns runs, Supplier<List<WorkerInfo>> workers, LongSupplier controlEpoch,
            QueryDispatcher permissions, RemoteTaskDispatcher tasks) {
        this.issuer = Objects.requireNonNull(issuer);
        this.installed = Objects.requireNonNull(installed);
        this.runs = Objects.requireNonNull(runs);
        this.workers = Objects.requireNonNull(workers);
        this.controlEpoch = Objects.requireNonNull(controlEpoch);
        this.permissions = Objects.requireNonNull(permissions);
        this.tasks = Objects.requireNonNull(tasks);
    }

    RetainedStageFileWindow.Joined read(QuerySession session, QualifiedTableName table,
            ConnectorReadSelection connectorSelection, ManagedSourceCatalog catalog,
            StageFileSnapshotAuthority.Selection selected, ExactManagedFileReference reference,
            long offset, int bytes) {
        if (!(catalog instanceof StageFileSnapshotAuthority fileCatalog)) {
            throw new UnsupportedOperationException("No retained FILE authority for the original catalog");
        }
        var query = session.queryAuthority().orElseThrow();
        Runnable check = () -> permissions.authorizeRetainedStageFile(session, table, connectorSelection, selected);
        try (var operation = query.enterOperation()) {
            var issued = issuer.issue(query, fileCatalog, selected, offset, bytes, installed,
                    workers.get(), controlEpoch.getAsLong(), check);
            Runnable requireCurrent = () -> {
                check.run();
                if (query.isClosed() || !issued.assignment().identity().revision()
                        .equals(fileCatalog.requireRetainedStageFile(selected))) {
                    throw new IllegalStateException("Retained FILE is no longer the original live query selection");
                }
            };
            var joined = runs.dispatch(issued, reference, requireCurrent,
                    () -> tasks.readRetainedStageFile(issued.event(), issued.assignment()));
            // Both original claim-close and the Worker response must match. An exception retains the pin,
            // and the already committed task read root remains owned by query recovery/physical drain.
            requireCurrent.run();
            catalog.unpinRetainedSnapshot(selected.key(), SourceRetentionIdentity.from(selected.snapshot()),
                    selected.pin());
            return joined;
        }
    }
}
