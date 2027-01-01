package org.pangrova.coordinator.query.execution.dispatch;

import org.pangrova.parser.api.ast.statement.AlterCatalogStatement;
import org.pangrova.parser.api.ast.statement.DescribeCatalogStatement;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.query.statement.DescribeRelation;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;

import org.pangrova.query.session.SessionTableNames;
import org.pangrova.metadata.resolution.QualifiedTableNames;
import org.pangrova.query.statement.StatementClassifier;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.parser.api.ast.CreateCatalogStatement;
import org.pangrova.parser.api.ast.CreateDynamicTableStatement;
import org.pangrova.parser.api.ast.CreateMaterializedViewStatement;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.AlterStageStatement;
import org.pangrova.parser.api.ast.statement.AlterVolumeStatement;
import org.pangrova.parser.api.ast.statement.CreateStageStatement;
import org.pangrova.parser.api.ast.statement.CreateVolumeStatement;
import org.pangrova.parser.api.ast.statement.DropStageStatement;
import org.pangrova.parser.api.ast.statement.DropVolumeStatement;
import org.pangrova.parser.api.ast.statement.DropDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.DropMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.parser.api.ast.statement.CreateSchemaStatement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement;
import org.pangrova.parser.api.ast.statement.DropCatalogStatement;
import org.pangrova.parser.api.ast.statement.CreateStorageProfileStatement;
import org.pangrova.parser.api.ast.statement.DropStorageProfileStatement;
import org.pangrova.parser.api.ast.statement.DropTableStatement;
import org.pangrova.parser.api.ast.statement.ExternalTableStatement;
import org.pangrova.parser.api.ast.statement.dml.DeleteStatement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.api.ast.statement.dml.UpdateStatement;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

/**
 * Stateless utility that enforces table-level access control for parsed statements.
 * Consolidates permission checking into a single location, replacing duplicate
 * {@code checkPermission()} implementations across dispatch layers.
 */
public final class PermissionChecker {

    private PermissionChecker() {}

    /**
     * Enforces table-level access control for the given statement.
     * Storage profile mutations require an authenticated actor and access-control
     * provider. Other checks retain their existing nullable bootstrap behavior.
     */
    public static void check(Statement stmt, QuerySession context,
                              AccessControl accessControl) {
        UserIdentity user = context == null ? null : context.userIdentity();
        if (StatementClassifier.isTenant(stmt) || StatementClassifier.isPrivilegeDdl(stmt)
                || stmt instanceof org.pangrova.parser.api.ast.statement.privilege.ShowPrivilegeMutationStatement) {
            if (accessControl == null || user == null) {
                throw new AccessDeniedException(StatementClassifier.isTenant(stmt)
                        ? "Authenticated tenant administrator is required"
                        : "Authenticated privilege administrator is required");
            }
            // The task's atomic persistence operation rechecks current grant-option authority under the mutation gate.
            return;
        }
        if (stmt instanceof org.pangrova.parser.api.ast.statement.ShowBackfillStatusStatement
                || stmt instanceof org.pangrova.parser.api.ast.statement.BackfillColumnStatement
                || stmt instanceof org.pangrova.parser.api.ast.statement.CancelBackfillStatement) {
            checkGeneratedBackfill(stmt, context, accessControl, user);
            return;
        }
        if (stmt instanceof org.pangrova.parser.api.ast.statement.DataQualityStatement) {
            if (accessControl == null || user == null || context.tenantId() == null || context.tenantId().isBlank()) {
                throw new AccessDeniedException("Quality SQL requires an authenticated tenant and access control");
            }
            var target = StatementTableTargets.resolve(stmt, context);
            checkReservedDynamicTableGeneration(stmt, target);
            if (stmt instanceof org.pangrova.parser.api.ast.statement.DataQualityStatement.Run) {
                accessControl.checkQualityRun(user, context.tenantId(),
                        target.catalog(), target.schema(), target.table());
            } else {
                boolean mutation = stmt instanceof org.pangrova.parser.api.ast.statement.DataQualityStatement.Create
                        || stmt instanceof org.pangrova.parser.api.ast.statement.DataQualityStatement.Drop;
                accessControl.checkQualityRuleMetadata(user, context.tenantId(),
                        target.catalog(), target.schema(), target.table(), mutation);
            }
            return;
        }
        if (stmt instanceof DescribeTableStatement describe) {
            checkDescribe(describe, context, accessControl, user);
            return;
        }
        if (stmt instanceof CreateStorageProfileStatement || stmt instanceof DropStorageProfileStatement) {
            if (accessControl == null || user == null) {
                throw new AccessDeniedException("Authenticated storage profile administrator is required");
            }
            String profileName = stmt instanceof CreateStorageProfileStatement create
                    ? create.profileName() : ((DropStorageProfileStatement) stmt).profileName();
            accessControl.checkCanManageStorageProfile(user, profileName);
            return;
        }
        if (StatementClassifier.isFileSpaceDdl(stmt)) {
            if (accessControl == null || user == null) {
                throw new AccessDeniedException("Authenticated volume or stage principal is required");
            }
            checkFileSpaceMutation(stmt, context, accessControl, user);
            return;
        }
        if (stmt instanceof CreateCatalogStatement || stmt instanceof DropCatalogStatement
                || stmt instanceof AlterCatalogStatement || stmt instanceof DescribeCatalogStatement) {
            if (accessControl == null || user == null) {
                throw new AccessDeniedException(
                        "Authenticated catalog principal and access-control provider are required");
            }
            checkCatalogPrivilege(stmt, accessControl, user);
            return;
        }
        if (stmt instanceof ExternalTableStatement && (accessControl == null || user == null)) {
            throw new AccessDeniedException(
                    "Authenticated external table principal and access-control provider are required");
        }
        if (stmt instanceof org.pangrova.parser.api.ast.statement.maintenance.CallStatement call
                && org.pangrova.query.statement.TableProcedureCall.bind(call).isBlobRead()
                && (accessControl == null || user == null || context == null)) {
            throw new AccessDeniedException("Reading a Blob requires an authenticated query");
        }
        boolean viewMutation = stmt instanceof org.pangrova.parser.api.ast.statement.CreateViewStatement
                || stmt instanceof org.pangrova.parser.api.ast.statement.DropViewStatement;
        if (viewMutation && (accessControl == null || user == null)) {
            throw new AccessDeniedException("Authenticated view principal and access-control provider are required");
        }
        if (stmt instanceof org.pangrova.parser.api.ast.statement.maintenance.CallStatement call
                && org.pangrova.query.statement.TableProcedureCall.bind(call).isCompactionStatus()
                && (accessControl == null || user == null)) {
            throw new AccessDeniedException("Authenticated compaction history authority is required");
        }
        QualifiedTableName parts = context == null ? null
                : StatementTableTargets.resolve(stmt, context);
        checkReservedDynamicTableGeneration(stmt, parts);
        if (accessControl == null || user == null) return;
        if (stmt instanceof CreateSchemaStatement create) {
            var name = create.schemaName().parts();
            if (name.isEmpty() || name.size() > 2) throw new IllegalArgumentException("Invalid schema name: " + name);
            String catalog = name.size() == 2 ? name.get(0) : SessionTableNames.defaultCatalog(context);
            accessControl.checkCanCreateSchema(user, catalog, name.get(name.size() - 1));
            return;
        }
        if (parts == null) return;
        switch (StatementClassifier.categorize(stmt)) {
            case DML -> checkDml(stmt, user, accessControl, parts.catalog(), parts.schema(), parts.table());
            case DDL -> checkDdl(stmt, user, accessControl, parts);
            case DYNAMIC_TABLE -> checkDynamicTable(stmt, user, accessControl, parts);
            case MATERIALIZED_VIEW -> checkMaterializedView(stmt, user, accessControl, parts);
            case INDEX, CLUSTERING ->
                accessControl.checkCanAlterTable(user, parts.catalog(), parts.schema(), parts.table());
            case MAINTENANCE -> checkMaintenance(stmt, user, accessControl, parts);
            default -> { /* Non-table operations have their own authority boundary. */ }
        }
    }

    private static void checkGeneratedBackfill(Statement statement, QuerySession context,
            AccessControl authority, UserIdentity user) {
        if (authority == null || user == null || context == null) {
            throw new AccessDeniedException("Authenticated generated backfill authority is required");
        }
        var table = StatementTableTargets.resolve(statement, context);
        checkReservedDynamicTableGeneration(statement, table);
        if (statement instanceof org.pangrova.parser.api.ast.statement.CancelBackfillStatement
                || statement instanceof org.pangrova.parser.api.ast.statement.BackfillColumnStatement) {
            authority.checkCanAlterTable(user, table.catalog(), table.schema(), table.table());
        } else {
            var read = authority.beginReadAuthorization(user);
            read.requireSelect(table.catalog(), table.schema(), table.table());
            read.requireUnfilteredMetadata(table.catalog(), table.schema(), table.table());
        }
    }

    private static void checkDescribe(DescribeTableStatement statement, QuerySession context,
            AccessControl authority, UserIdentity user) {
        if (authority == null || user == null || context == null) {
            throw new AccessDeniedException("Authenticated DESCRIBE authority is required");
        }
        var target = DescribeRelation.resolve(statement, context);
        var base = target.base();
        if (AccessControlEnforcer.isReservedDynamicTableGeneration(base)) {
            throw new AccessDeniedException("Direct access to the materialization namespace is forbidden");
        }
        if (target.relation().metadataKind().isPresent()) {
            authority.checkCanReadTableMetadata(user, base.catalog(), base.schema(), base.table());
        } else {
            authority.checkCanShowColumns(user, base.catalog(), base.schema(), base.table());
        }
    }

    private static void checkMaintenance(Statement stmt, UserIdentity user,
            AccessControl accessControl, QualifiedTableName parts) {
        boolean readOnly = stmt instanceof org.pangrova.parser.api.ast.statement.maintenance.AnalyzeStatement
                || (stmt instanceof org.pangrova.parser.api.ast.statement.maintenance.CallStatement call
                && org.pangrova.query.statement.TableProcedureCall.bind(call).readsTableData());
        if (readOnly) {
            accessControl.checkCanSelectFromTable(user, parts.catalog(), parts.schema(), parts.table());
        } else {
            accessControl.checkCanAlterTable(user, parts.catalog(), parts.schema(), parts.table());
        }
    }

    private static void checkFileSpaceMutation(Statement stmt, QuerySession context,
            AccessControl accessControl, UserIdentity user) {
        FileSpaceTarget target = fileSpaceTarget(stmt, context);
        String catalog = target.catalog();
        String schema = target.schema();
        String name = target.name();
        if (stmt instanceof CreateVolumeStatement create) {
            accessControl.checkCanCreateVolume(user, catalog, schema, name, create.external());
        } else if (stmt instanceof CreateStageStatement) {
            accessControl.checkCanCreateStage(user, catalog, schema, name);
        } else if (stmt instanceof AlterVolumeStatement || stmt instanceof DropVolumeStatement) {
            accessControl.checkCanManageVolume(user, catalog, schema, name);
        } else {
            accessControl.checkCanManageStage(user, catalog, schema, name);
        }
    }

    private static FileSpaceTarget fileSpaceTarget(Statement stmt,
            QuerySession context) {
        QualifiedTableName ref = SessionTableNames.resolveTableRef(fileSpaceName(stmt).parts(), context);
        return new FileSpaceTarget(ref.catalog(), ref.schema(), ref.table());
    }

    private static Identifier fileSpaceName(Statement stmt) {
        if (stmt instanceof CreateVolumeStatement create) {
            return create.name();
        }
        if (stmt instanceof AlterVolumeStatement alter) {
            return alter.name();
        }
        if (stmt instanceof DropVolumeStatement drop) {
            return drop.name();
        }
        if (stmt instanceof CreateStageStatement create) {
            return create.name();
        }
        if (stmt instanceof AlterStageStatement alter) {
            return alter.name();
        }
        return ((DropStageStatement) stmt).name();
    }

    private record FileSpaceTarget(String catalog, String schema, String name) {}

    private static void checkReservedDynamicTableGeneration(Statement stmt,
            QualifiedTableName parts) {
        if (parts != null && AccessControlEnforcer.isReservedDynamicTableGeneration(parts)) {
            throw new AccessDeniedException("Dynamic Table physical generation names are reserved");
        }
        if (stmt instanceof AlterTableStatement.RenameTable rename && parts != null) {
            var target = QualifiedTableNames.resolveRenameTarget(rename.newName().parts(), parts);
            if (AccessControlEnforcer.isReservedDynamicTableGeneration(target)) {
                throw new AccessDeniedException("Dynamic Table physical generation names are reserved");
            }
        }
    }

    private static void checkDynamicTable(Statement stmt, UserIdentity user,
            AccessControl accessControl, QualifiedTableName table) {
        if (stmt instanceof CreateDynamicTableStatement
                || stmt instanceof org.pangrova.parser.api.ast.CreateContinuousQueryStatement) {
            accessControl.checkCanCreateTable(user, table.catalog(), table.schema(), table.table());
        } else if (stmt instanceof DropDynamicTableStatement) {
            accessControl.checkCanDropTable(user, table.catalog(), table.schema(), table.table());
        } else {
            accessControl.checkCanAlterTable(user, table.catalog(), table.schema(), table.table());
        }
    }

    private static void checkMaterializedView(Statement stmt, UserIdentity user,
            AccessControl accessControl, QualifiedTableName table) {
        if (stmt instanceof CreateMaterializedViewStatement) {
            accessControl.checkCanCreateTable(user, table.catalog(), table.schema(), table.table());
        } else if (stmt instanceof DropMaterializedViewStatement) {
            accessControl.checkCanDropTable(user, table.catalog(), table.schema(), table.table());
        } else if (stmt instanceof RefreshMaterializedViewStatement
                || stmt instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewStatement) {
            accessControl.checkCanAlterTable(user, table.catalog(), table.schema(), table.table());
        }
    }

    private static void checkCatalogPrivilege(Statement stmt, AccessControl accessControl, UserIdentity user) {
        if (stmt instanceof CreateCatalogStatement create) {
            accessControl.checkCanCreateCatalog(user, create.name());
        } else if (stmt instanceof DropCatalogStatement drop) {
            accessControl.checkCanDropCatalog(user, drop.name());
        } else if (stmt instanceof AlterCatalogStatement alter) {
            accessControl.checkCanAlterCatalog(user, alter.name());
        } else {
            accessControl.checkCanAccessCatalog(user, ((DescribeCatalogStatement) stmt).name());
        }
    }

    private static void checkDml(Statement stmt, UserIdentity user,
                                  AccessControl ac, String c, String s, String t) {
        if (stmt instanceof DeleteStatement) {
            ac.checkCanDeleteFromTable(user, c, s, t);
        } else if (stmt instanceof UpdateStatement) {
            ac.checkCanUpdateTable(user, c, s, t);
        } else if (stmt instanceof MergeStatement merge) {
            for (var clause : merge.clauses()) {
                if (clause instanceof MergeStatement.MergeClause.WhenMatchedUpdate) {
                    ac.checkCanUpdateTable(user, c, s, t);
                }
                if (clause instanceof MergeStatement.MergeClause.WhenMatchedDelete) {
                    ac.checkCanDeleteFromTable(user, c, s, t);
                }
                if (clause instanceof MergeStatement.MergeClause.WhenNotMatchedInsert) {
                    ac.checkCanInsertIntoTable(user, c, s, t);
                }
            }
        } else {
            ac.checkCanInsertIntoTable(user, c, s, t);
        }
    }

    private static void checkDdl(Statement stmt, UserIdentity user,
                                  AccessControl ac, QualifiedTableName source) {
        String c = source.catalog();
        String s = source.schema();
        String t = source.table();
        if (stmt instanceof org.pangrova.parser.api.ast.statement.CreateViewStatement create) {
            ac.checkCanCreateView(user, c, s, t, create.orReplace());
        } else if (stmt instanceof org.pangrova.parser.api.ast.statement.DropViewStatement) {
            ac.checkCanDropView(user, c, s, t);
        } else if (stmt instanceof DropTableStatement) {
            ac.checkCanDropTable(user, c, s, t);
        } else if (stmt instanceof ExternalTableStatement) {
            ac.checkExternalRegistration(user, c, s, t, stmt instanceof ExternalTableStatement.Register);
        } else if (stmt instanceof CreateTableStatement || stmt instanceof CreateTableAsSelectStatement) {
            ac.checkCanCreateTable(user, c, s, t);
        } else if (stmt instanceof AlterTableStatement.RenameTable rename) {
            var target = QualifiedTableNames.resolveRenameTarget(rename.newName().parts(), source);
            ac.checkCanRenameTable(user, c, s, t, target.catalog(), target.schema(), target.table());
        } else {
            ac.checkCanAlterTable(user, c, s, t);
        }
    }
}
