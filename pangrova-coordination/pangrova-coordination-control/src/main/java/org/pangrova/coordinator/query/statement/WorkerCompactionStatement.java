package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.CompactionWorkStatistics;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Optional;

/** Translates the existing governed SQL/automatic source into the format-neutral Worker host contract. */
final class WorkerCompactionStatement {
    private WorkerCompactionStatement() {}

    record Source(QualifiedTableName name, TableControlRecord record, ConnectorMetadata metadata,
            ConnectorSession session, ConnectorTableHandle handle) {}

    static Optional<WorkerCompactionRunHost.Target> bind(CatalogRegistry catalogs, TableControlService control,
            Source source, MaintenanceOperation operation, String mode) {
        return bind(catalogs, control, source, operation, mode, () -> { });
    }

    static Optional<WorkerCompactionRunHost.Target> bind(CatalogRegistry catalogs, TableControlService control,
            Source source, MaintenanceOperation operation, String mode, Runnable requireActive) {
        requireActive.run();
        var session = source.session();
        var metadata = source.metadata();
        var ref = source.name();
        String tenant = session.getProperties().getOrDefault("tenant_id", "");
        if (tenant.isBlank() || session.getUser().isBlank()) {
            return Optional.empty();
        }
        var descriptor = catalogs.getCatalog(ref.catalog()).getDescriptor();
        if (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)) {
            throw new AccessDeniedException("Maintenance tenant does not own the catalog deployment");
        }
        // Selection is metadata only; the host still qualifies the deployment and original durable owner.
        var selected = metadata.selectWorkerCompactionSource(session, source.handle());
        if (selected.isEmpty()) {
            return Optional.empty();
        }
        var physical = selected.orElseThrow();
        var security = SecurityContext.newBuilder().setTenantId(tenant).setPrincipal(session.getUser())
                .setPolicyContextHash(session.getProperties().getOrDefault("pangrova.policy_context_hash", ""))
                .build();
        return Optional.of(new WorkerCompactionRunHost.Target(
                source.record(), operation, mode, physical.version().token(), physical.identity(),
                CatalogExecutionBindingFactory.from(descriptor), security,
                run -> CompactionMaintenanceProvider.resolve(metadata, session, source.handle(), run),
                physical.recordedPlannerRequired(), () -> {
                    requireActive.run();
                    var current = catalogs.getCatalog(ref.catalog()).getDescriptor();
                    if (!descriptor.identity().equals(current.identity())) {
                        throw new IllegalStateException("Compaction catalog deployment changed after admission");
                    }
                    var record = source.record();
                    var name = new org.pangrova.connector.api.metadata.table.SchemaTableName(
                            record.schema(), record.table());
                    var identity = metadata.currentCompactionIdentity(session, name, record.format(),
                            record.formatTableUuid(), record.formatLocation());
                    control.requireActiveIdentity(record, identity, operation.name());
                }));
    }

    static ConnectorTableHandle lookup(ConnectorMetadata metadata, ConnectorSession session,
            TableControlRecord record) {
        return metadata.getCompactionTableHandle(session,
                new org.pangrova.connector.api.metadata.table.SchemaTableName(record.schema(), record.table()),
                record.format(), record.formatTableUuid(), record.formatLocation());
    }

    static List<TypedRow> rows(WorkerCompactionRunHost.Outcome outcome) {
        var run = outcome.run();
        if (run.state() == MaintenanceRunState.SKIPPED) return List.of();
        var statistics = outcome.statistics();
        var publication = outcome.publication();
        var acknowledged = publication.map(CompactionPublicationMetrics::acknowledged);
        var durable = CompactionPublicationMetrics.fromDetails(run.details());
        if (acknowledged.isPresent() && durable.isPresent() && !acknowledged.equals(durable)) {
            throw new IllegalStateException("Compaction acknowledgement differs from its exact terminal counts");
        }
        var published = durable.or(() -> acknowledged);
        return List.of(TypedRow.builder().putString("result", "COMPACT")
                .putString("task_id", run.runId().toString()).putString("snapshot_id", run.versionAfter())
                // Estimated inputs and staged candidate outputs never become publication metrics.
                .putRaw("pages", statistics.map(CompactionWorkStatistics::pages).orElse(null))
                .putRaw("groups", statistics.map(CompactionWorkStatistics::groups).orElse(null))
                .putRaw("input_files", statistics.map(CompactionWorkStatistics::estimatedInputFiles).orElse(null))
                .putRaw("input_bytes", statistics.map(CompactionWorkStatistics::estimatedInputBytes).orElse(null))
                .putRaw("output_files", statistics.map(CompactionWorkStatistics::stagedOutputFiles).orElse(null))
                .putRaw("output_bytes", statistics.map(CompactionWorkStatistics::stagedOutputBytes).orElse(null))
                // A lost acknowledgement can recover only the counts committed atomically with
                // the original terminal receipt. The actual acknowledgement replay flag stays unknown.
                .putRaw("files_compacted", published.map(CompactionPublicationMetrics::inputFilesReplaced)
                        .orElse(null))
                .putRaw("files_produced", published.map(CompactionPublicationMetrics::outputFilesPublished)
                        .orElse(null))
                .putRaw("already_published", publication.map(CompactionMaintenance.Publication::alreadyPublished)
                        .map(String::valueOf).orElse(null))
                .build());
    }
}
