package org.pangrova.coordinator.ai.branch;

import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.metadata.resolution.ConnectorTableLookup;
import org.pangrova.parser.api.ast.statement.CreateBranchStatement;
import org.pangrova.parser.api.ast.statement.CreateTagStatement;
import org.pangrova.parser.api.ast.statement.DropBranchStatement;
import org.pangrova.parser.api.ast.statement.DropTagStatement;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Executes branch and tag DDL statements by dispatching to connector-specific
 * implementations (Iceberg ManageSnapshots / Paimon native branch API).
 *
 * <p>Handles: CREATE/DROP BRANCH and CREATE/DROP TAG.
 * Enforces ALTER privilege via RBAC before mutation operations.</p>
 */
public final class BranchDdlExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(BranchDdlExecutor.class);

    private final BranchDdlContext deps;

    public BranchDdlExecutor(BranchDdlContext deps) {
        this.deps = deps;
    }

    /** Executes CREATE BRANCH after enforcing ALTER privileges. */
    public List<TypedRow> executeCreateBranch(CreateBranchStatement stmt, QuerySession context) {
        QualifiedTableName tableRef = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        var target = requireMutation(tableRef, context);

        try {
            target.metadata().createBranch(target.session(), target.handle(), stmt.branchName(),
                    new org.pangrova.connector.api.metadata.BranchCreationOptions(
                            stmt.fromSnapshot(), stmt.fromTag(), java.util.OptionalLong.empty()));
        } catch (UnsupportedOperationException e) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Connector for catalog '%s' does not support branch operations"
                            .formatted(tableRef.catalog()));
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().contains("already exists")) {
                throw new PangrovaException(PangrovaErrorCode.AI_BRANCH_ALREADY_EXISTS,
                        "Branch '%s' already exists on table %s"
                                .formatted(stmt.branchName(), tableRef));
            }
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_DDL_FAILED, e.getMessage());
        }

        LOG.info("action=create_branch table={} branch={}", tableRef, stmt.branchName());
        return List.of(TypedRow.builder()
                .putString("result", "BRANCH CREATED")
                .putString("table", tableRef.toString())
                .putString("branch", stmt.branchName())
                .build());
    }

    /** Executes DROP BRANCH after enforcing ALTER privileges. */
    public List<TypedRow> executeDropBranch(DropBranchStatement stmt, QuerySession context) {
        QualifiedTableName tableRef = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        var target = requireMutation(tableRef, context);

        try {
            target.metadata().dropBranch(target.session(), target.handle(), stmt.branchName());
        } catch (UnsupportedOperationException e) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Connector for catalog '%s' does not support branch operations"
                            .formatted(tableRef.catalog()));
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().contains("not found")) {
                throw new PangrovaException(PangrovaErrorCode.AI_BRANCH_NOT_FOUND,
                        "Branch '%s' not found on table %s"
                                .formatted(stmt.branchName(), tableRef));
            }
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_DDL_FAILED, e.getMessage());
        }

        LOG.info("action=drop_branch table={} branch={}", tableRef, stmt.branchName());
        return List.of(TypedRow.builder()
                .putString("result", "BRANCH DROPPED")
                .putString("table", tableRef.toString())
                .putString("branch", stmt.branchName())
                .build());
    }

    /** Executes CREATE TAG after enforcing ALTER privileges. */
    public List<TypedRow> executeCreateTag(CreateTagStatement stmt, QuerySession context) {
        QualifiedTableName tableRef = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        var target = requireMutation(tableRef, context);

        try {
            target.metadata().createTag(target.session(), target.handle(), stmt.tagName());
        } catch (UnsupportedOperationException e) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Connector for catalog '%s' does not support tag operations"
                            .formatted(tableRef.catalog()));
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().contains("already exists")) {
                throw new PangrovaException(PangrovaErrorCode.AI_BRANCH_ALREADY_EXISTS,
                        "Tag '%s' already exists on table %s"
                                .formatted(stmt.tagName(), tableRef));
            }
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_DDL_FAILED, e.getMessage());
        }

        LOG.info("action=create_tag table={} tag={}", tableRef, stmt.tagName());
        return List.of(TypedRow.builder()
                .putString("result", "TAG CREATED")
                .putString("table", tableRef.toString())
                .putString("tag", stmt.tagName())
                .build());
    }

    /** Executes DROP TAG after enforcing ALTER privileges. */
    public List<TypedRow> executeDropTag(DropTagStatement stmt, QuerySession context) {
        QualifiedTableName tableRef = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        var target = requireMutation(tableRef, context);

        try {
            target.metadata().dropTag(target.session(), target.handle(), stmt.tagName());
        } catch (UnsupportedOperationException e) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Connector for catalog '%s' does not support tag operations"
                            .formatted(tableRef.catalog()));
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().contains("not found")) {
                throw new PangrovaException(PangrovaErrorCode.AI_BRANCH_NOT_FOUND,
                        "Tag '%s' not found on table %s"
                                .formatted(stmt.tagName(), tableRef));
            }
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_DDL_FAILED, e.getMessage());
        }

        LOG.info("action=drop_tag table={} tag={}", tableRef, stmt.tagName());
        return List.of(TypedRow.builder()
                .putString("result", "TAG DROPPED")
                .putString("table", tableRef.toString())
                .putString("tag", stmt.tagName())
                .build());
    }

    /** Verifies read access, tenant visibility and connector support before issuing a session mutation. */
    public org.pangrova.query.api.session.BranchSelection selectBranch(
            org.pangrova.parser.api.ast.statement.UseBranchStatement statement, QuerySession context) {
        var table = SessionTableNames.resolveTableRef(statement.tableName().parts(), context);
        var authorization = deps.accessControl();
        if (authorization == null || context.userIdentity() == null) {
            throw new org.pangrova.security.api.exception.AccessDeniedException("Authenticated branch reader required");
        }
        authorization.checkCanSelectFromTable(context.userIdentity(), table.catalog(), table.schema(), table.table());
        deps.catalogRegistry().requireVisibleDescriptor(table.catalog(), context.tenantId());
        var session = SessionContextConverter.toConnectorSession(context, table.catalog(), table.schema());
        var metadata = deps.catalogRegistry().metadataForQuery(table.catalog(), session);
        ConnectorTableLookup.requireTableHandle(metadata, session, table);
        String branch = statement.branchName();
        boolean clear = branch.equalsIgnoreCase("main");
        if (!clear && metadata.resolveRefSnapshotId(session, new SchemaTableName(table.schema(), table.table()),
                "BRANCH", branch).orElse(0L) <= 0L) {
            throw new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Branch unavailable for this table: " + branch);
        }
        return new org.pangrova.query.api.session.BranchSelection(
                org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors.tableKey(
                        table.catalog(), table.schema(), table.table()), clear ? null : branch);
    }

    private void checkAlterPrivilege(QualifiedTableName tableRef, UserIdentity user) {
        AccessControl ac = deps.accessControl();
        if (ac == null || user == null) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Authenticated branch mutation authority required");
        }
        ac.checkCanAlterTable(user, tableRef.catalog(), tableRef.schema(), tableRef.table());
    }

    private Mutation requireMutation(QualifiedTableName table, QuerySession context) {
        checkAlterPrivilege(table, context.userIdentity());
        var registry = deps.catalogRegistry();
        var deployment = registry.requireVisibleDescriptor(table.catalog(), context.tenantId());
        var current = registry.requireCurrentMetadataReadIdentity(table.catalog(), context.tenantId());
        registry.requireLocalDeployment(deployment.identity());
        var control = registry.tableControl();
        control.requireManagedForDdl(table.catalog(), table.schema(), table.table(), "ALTER TABLE");
        var session = SessionContextConverter.toConnectorSession(context, table.catalog(), table.schema());
        var selected = registry.queryCatalog(table.catalog(), session);
        var metadata = selected.metadata();
        registry.requireLocalDeployment(selected.handle().getDescriptor().identity());
        var handle = ConnectorTableLookup.requireTableHandle(metadata, session, table);
        if (control.enforcing()) {
            control.requireManagedForDdl(table.catalog(), table.schema(), table.table(), "ALTER TABLE",
                    metadata.getTableIdentity(session, handle));
        }
        if (!current.equals(registry.requireCurrentCatalogIdentity(table.catalog()))) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Catalog deployment changed during branch authorization");
        }
        return new Mutation(metadata, session, handle);
    }

    private record Mutation(ConnectorMetadata metadata, ConnectorSession session, ConnectorTableHandle handle) {}
}
