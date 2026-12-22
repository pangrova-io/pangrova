package org.pangrova.persistence.ai.postgresql.embedding;

import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.PrivilegeGrants;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * Resolves model authority from the {@code MODEL} privileges granted to the caller's current
 * effective roles, which is the same set the Coordinator's policy plane evaluates.
 *
 * <p>The registry therefore adds no authority of its own: a model definition is protected only by
 * grants an administrator can create and revoke with SQL, and revocation is visible to every
 * reader of this store as soon as it is committed.</p>
 */
final class EmbeddingModelGrantAuthority {

    private EmbeddingModelGrantAuthority() {
    }

    /**
     * Reads the caller's current grants on the supplied transaction. Roles come from direct user
     * assignments and from the identity groups mapped onto them, so a role granted through an
     * external identity provider authorizes model access the same way a direct grant does.
     */
    static List<PrivilegeGrant> currentGrants(Connection connection, UserIdentity user) throws SQLException {
        return JdbcRoleStore.read(connection, user.principal(), user.groups()).grants();
    }

    static boolean covers(List<PrivilegeGrant> grants, String modelName, Privilege required) {
        return PrivilegeGrants.coversModel(grants, modelName, required);
    }

    /** Fails closed with the registry's own denial so SQL callers get a stable error class. */
    static void require(List<PrivilegeGrant> grants, UserIdentity user, String modelName,
                        Privilege required, String operation) {
        if (!covers(grants, modelName, required)) {
            throw new EmbeddingRegistryAccessDeniedException(user.principal(), operation, modelName);
        }
    }
}
