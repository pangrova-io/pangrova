package org.pangrova.semantic.api.version;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.semantic.api.identity.SemanticViewId;

/**
 * Authorization for one Semantic View metadata statement. Source checks authorize a
 * definition reference only. They must never issue table data or execution permissions.
 */
@Experimental
public interface SemanticViewAccess {
    /** Recheck the authenticated tenant and the lifetime of the statement's authority. */
    void requireActor(UserIdentity user, String tenantId);

    void checkCreate(UserIdentity user, SemanticViewId view);

    void checkPublish(UserIdentity user, SemanticViewId view);

    void checkSource(UserIdentity user, String tenantId, QualifiedTableName source);

    void checkShow(UserIdentity user, String tenantId, String catalog, String schema);
}
