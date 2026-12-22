package org.pangrova.coordinator.query.statement;

import org.pangrova.query.session.SessionTableNames;
import org.pangrova.metadata.resolution.ConnectorTableLookup;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.policy.TablePolicyAssignmentService;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.resolution.MetadataService;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.mask.ColumnMaskRecord;
import org.pangrova.persistence.security.api.mask.ColumnMaskStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * Table-control DDL side effects: adoption/unlinking of external tables and the
 * governance state that is keyed either by name or by stable table ID.
 *
 * <p>Kept beside {@link DdlExecutor} rather than inside it so ownership and
 * governance mutations stay readable as one unit; the executor only routes
 * statements here.</p>
 */
final class TableControlDdlOperations {

    private static final Logger LOG = LoggerFactory.getLogger(TableControlDdlOperations.class);

    private final CatalogRegistry catalogRegistry;
    private volatile TableControlMaintenanceService maintenancePolicyService;
    private volatile org.pangrova.coordinator.query.audit.TableControlAuditEmitter audit;
    private volatile MetadataService metadataService;
    private volatile ColumnMaskStore columnMaskStore;

    TableControlDdlOperations(CatalogRegistry catalogRegistry) {
        this.catalogRegistry = catalogRegistry;
    }

    void setMaintenancePolicyService(TableControlMaintenanceService service) {
        this.maintenancePolicyService = service;
    }

    void setAudit(org.pangrova.coordinator.query.audit.TableControlAuditEmitter emitter) {
        this.audit = emitter;
    }

    void setMetadataService(MetadataService service) {
        this.metadataService = service;
    }

    void setColumnMaskStore(ColumnMaskStore store) {
        this.columnMaskStore = store;
    }

    MetadataService metadataService() {
        return metadataService;
    }

    /** Adopts an external table as LINKED. The physical table is not modified. */
    List<TypedRow> adopt(AlterTableStatement.Adopt stmt, QuerySession context) {
        QualifiedTableName ref = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        ConnectorSession session = SessionContextConverter.toConnectorSession(context, ref.catalog(), ref.schema());
        ConnectorMetadata metadata = ConnectorTableLookup.getMetadata(catalogRegistry, ref.catalog(), session);
        ConnectorTableHandle handle = ConnectorTableLookup.requireTableHandle(metadata, session, ref);
        String owner = actor(context);
        validateAdoptionPolicy(stmt.properties());
        var identity = metadata.getTableIdentity(session, handle);
        var version = metadata.observeVersion(session, handle);
        TableControlRecord record = catalogRegistry.tableControl().registrations().adopt(
                ref.catalog(), ref.schema(), ref.table(), owner, identity, version, context.tenantId());
        applyMaintenancePolicy(record, stmt.properties(), owner);
        var emitter = audit;
        if (emitter != null) {
            emitter.adopted(context, ref, record);
        }
        LOG.info("event=table_adopted table={} formatUuid={}", ref,
                identity.map(value -> value.formatTableUuid()).orElse("<unknown>"));
        return List.of();
    }

    /** Removes LINKED control state. The physical table and its data are untouched. */
    List<TypedRow> unlink(AlterTableStatement.Unlink stmt, QuerySession context) {
        QualifiedTableName ref = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        TableControlRecord record = catalogRegistry.tableControl().registrations().unlink(
                ref.catalog(), ref.schema(), ref.table());
        purgeTableState(record, context);
        var emitter = audit;
        if (emitter != null) {
            emitter.unlinked(context, ref, record);
        }
        LOG.info("event=table_unlinked table={}", ref);
        return List.of();
    }

    /**
     * Drops state scoped to a retired control record. Governance bindings and
     * collected statistics are keyed by the stable table_id, so leaving them
     * behind would attach the old table's policy and cardinalities to any record
     * that reused the ID.
     */
    void purgeTableState(TableControlRecord record, QuerySession context) {
        if (record == null) {
            return;
        }
        MetadataService service = metadataService;
        if (service != null) {
            service.clearTableTags(SessionContextConverter.toMetadataSessionContext(context), record.tableId());
        }
        var binder = catalogRegistry.tableGovernance();
        if (binder != null) {
            binder.purge(record.tableId());
        }
        catalogRegistry.tableStatistics().purge(record.tableId());
    }

    void requireAssignableTable(QualifiedTableName ref) {
        if (!catalogRegistry.tableControl().enabled()) {
            return;
        }
        requirePolicyAssignmentService().requireAssignableTable(ref.catalog(), ref.schema(), ref.table());
    }

    /**
     * Carries name-keyed governance across a rename. Durable tags are moved
     * first, which re-derives tag-based masks at the new name and withdraws them
     * from the old one; remaining masks (manually authored, not tag-derived) are
     * re-keyed explicitly so a renamed table is never left unmasked.
     */
    void moveNameScopedGovernance(QualifiedTableName from, QualifiedTableName to,
            List<String> columns, QuerySession context) {
        MetadataService service = metadataService;
        var identity = catalogRegistry.tableControl().find(to.catalog(), to.schema(), to.table());
        if (service != null && identity.isPresent()) {
            service.renameTableTags(SessionContextConverter.toMetadataSessionContext(context),
                    new QualifiedTableRef(from.catalog(), from.schema(), from.table()),
                    new QualifiedTableRef(to.catalog(), to.schema(), to.table()));
        }
        var store = columnMaskStore;
        if (store == null || identity.isEmpty()) {
            return;
        }
        int moved = 0;
        for (String column : columns) {
            for (var mask : store.getMasks(identity.orElseThrow().tableId(),
                    from.catalog(), from.schema(), from.table(), column)) {
                if (!mask.maskName().startsWith("auto_pii_")) {
                    store.saveMask(new ColumnMaskRecord(0, mask.maskName(),
                        to.catalog(), to.schema(), to.table(), column, mask.maskExpression(),
                        mask.applyToRoles(), mask.exemptRoles(), mask.enabled(), mask.tableId()));
                }
                store.deleteMask(mask.maskId());
                moved++;
            }
        }
        if (moved > 0) {
            LOG.info("event=column_masks_migrated from={} to={} masks={}", from, to, moved);
        }
    }

    /** Drops masks keyed by the retired name so a recreated table starts ungoverned. */
    void purgeColumnMasks(TableControlRecord record, List<String> columns) {
        var store = columnMaskStore;
        if (store == null || columns.isEmpty()) {
            return;
        }
        int removed = 0;
        for (String column : columns) {
            for (var mask : store.getMasks(record.tableId(),
                    record.catalog(), record.schema(), record.table(), column)) {
                store.deleteMask(mask.maskId());
                removed++;
            }
        }
        if (removed > 0) {
            LOG.info("event=column_masks_purged table={} masks={}", record.qualifiedName(), removed);
        }
    }

    private TablePolicyAssignmentService requirePolicyAssignmentService() {
        return catalogRegistry.tableGovernance();
    }

    private void validateAdoptionPolicy(Map<String, String> properties) {
        var service = maintenancePolicyService;
        if (service == null) {
            if (!properties.isEmpty()) {
                throw new PangrovaException(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE,
                        "ADOPT WITH is unavailable: maintenance policy storage is not configured");
            }
            return;
        }
        service.validateAdoptionProperties(OwnershipMode.LINKED, properties);
    }

    private void applyMaintenancePolicy(TableControlRecord record,
            Map<String, String> properties, String actor) {
        var service = maintenancePolicyService;
        if (service == null) {
            if (!properties.isEmpty()) {
                throw new PangrovaException(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE,
                        "ADOPT WITH is unavailable: maintenance policy storage is not configured");
            }
            return;
        }
        service.applyAdoptionProperties(record, properties, actor);
    }

    private static String actor(QuerySession context) {
        return context.userIdentity() == null ? "" : context.userIdentity().principal();
    }
}
