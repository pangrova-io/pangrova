package org.pangrova.persistence.workflow.api.security;

import org.pangrova.common.api.annotation.Experimental;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

/**
 * Revalidates a deferred table write against current table, catalog and policy state on the
 * caller-owned transaction connection.
 */
@FunctionalInterface
@Experimental
public interface TableControlWriteAuthority {

    /** Returns the same direct roles used to validate this scope. */
    Set<String> requireCurrent(Connection connection, String principal, DeferredAuthorizationScope scope)
            throws SQLException;

    /** Same metadata owner, current raw SELECT only; providers without this scope fail closed. */
    default void requireRawSelect(Connection connection, String principal,
            DeferredAuthorizationScope.TablePermission permission) throws SQLException {
        throw new UnsupportedOperationException("Current raw SELECT ownership is unavailable");
    }
}
