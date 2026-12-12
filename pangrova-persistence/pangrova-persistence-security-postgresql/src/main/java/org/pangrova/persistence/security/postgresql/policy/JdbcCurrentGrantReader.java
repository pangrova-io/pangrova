package org.pangrova.persistence.security.postgresql.policy;

import org.pangrova.persistence.jdbc.api.security.policy.CurrentGrantReader;
import org.pangrova.security.api.policy.PrivilegeGrant;

import java.sql.Array;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;

/** Reads current role grants without owning or finishing the caller transaction. */
public final class JdbcCurrentGrantReader implements CurrentGrantReader {
    @Override
    public List<PrivilegeGrant> readRoleGrants(Connection connection, Set<String> roles) throws SQLException {
        if (roles.isEmpty()) {
            return List.of();
        }
        // Grant lineage is chosen by issuance order, so the store order is part of the contract.
        try (var statement = connection.prepareStatement(
                "SELECT * FROM security_grants WHERE role_name = ANY (?) ORDER BY grant_id")) {
            Array names = connection.createArrayOf("text", roles.toArray(String[]::new));
            try {
                statement.setArray(1, names);
                try (var result = statement.executeQuery()) {
                    return JdbcGrantStore.collectGrants(result);
                }
            } finally {
                names.free();
            }
        }
    }
}
