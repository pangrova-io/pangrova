package org.pangrova.semantic.version;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.semantic.api.identity.SemanticViewId;
import org.pangrova.semantic.api.version.SemanticViewAccess;

/** Uses the configured table and schema policy for Semantic View metadata. */
record SemanticViewPolicy(AccessControl policy) implements SemanticViewAccess {
    @Override
    public void requireActor(UserIdentity user, String tenantId) {
        if (policy == null || user == null || user.principal() == null || user.principal().isBlank()
                || tenantId == null || tenantId.isBlank()) {
            throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                    "Semantic View operations require an authenticated tenant context");
        }
    }

    @Override
    public void checkCreate(UserIdentity user, SemanticViewId view) {
        policy.checkCanCreateTable(user, view.catalogName(), view.schemaName(), view.viewName());
    }

    @Override
    public void checkPublish(UserIdentity user, SemanticViewId view) {
        policy.checkCanAlterTable(user, view.catalogName(), view.schemaName(), view.viewName());
    }

    @Override
    public void checkSource(UserIdentity user, String tenantId, QualifiedTableName source) {
        policy.checkCanSelectFromTable(user, source.catalog(), source.schema(), source.table());
    }

    @Override
    public void checkShow(UserIdentity user, String tenantId, String catalog, String schema) {
        policy.checkCanAccessSchema(user, catalog, schema);
        policy.checkCanShowTables(user, catalog, schema);
    }
}
