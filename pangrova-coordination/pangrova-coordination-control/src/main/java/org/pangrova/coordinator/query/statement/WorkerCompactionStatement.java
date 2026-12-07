package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.resolution.ConnectorTableLookup;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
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
        var session = source.session();
        var metadata = source.metadata();
        var ref = source.name();
        String tenant = session.getProperties().getOrDefault("tenant_id", "");
        String version = metadata.observeVersion(session, source.handle())
                .map(token -> token.token()).orElse("");
        var physical = metadata.getTableIdentity(session, source.handle());
        if (tenant.isBlank() || session.getUser().isBlank() || version.isBlank() || physical.isEmpty()) {
            return Optional.empty();
        }
        var descriptor = catalogs.getCatalog(ref.catalog()).getDescriptor();
        if (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)) {
            throw new AccessDeniedException("Maintenance tenant does not own the catalog deployment");
        }
        var security = SecurityContext.newBuilder().setTenantId(tenant).setPrincipal(session.getUser())
                .setPolicyContextHash(session.getProperties().getOrDefault("pangrova.policy_context_hash", ""))
                .build();
        return Optional.of(new WorkerCompactionRunHost.Target(
                source.record(), operation, mode, version, physical.orElseThrow(),
                CatalogExecutionBindingFactory.from(descriptor), security,
                run -> metadata.compactionMaintenance(session, source.handle(), run), () -> {
                    var fresh = ConnectorTableLookup.requireTableHandle(metadata, session, ref);
                    control.requireActiveIdentity(
                            source.record(), metadata.getTableIdentity(session, fresh), operation.name());
                    var current = catalogs.getCatalog(ref.catalog()).getDescriptor();
                    if (!descriptor.identity().equals(current.identity())) {
                        throw new IllegalStateException("Compaction catalog deployment changed after admission");
                    }
                }));
    }

    static List<TypedRow> rows(WorkerCompactionRunHost.Outcome outcome) {
        var run = outcome.run();
        if (run.state() == MaintenanceRunState.SKIPPED) return List.of();
        var builder = TypedRow.builder().putString("result", "COMPACT")
                .putString("task_id", run.runId().toString()).putString("snapshot_id", run.versionAfter());
        outcome.publication().ifPresent(publication -> builder
                .putLong("files_compacted", publication.inputFilesReplaced())
                .putLong("files_produced", publication.outputFilesPublished()));
        return List.of(builder.build());
    }
}
