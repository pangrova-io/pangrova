package org.pangrova.testing.integration.e2e;

import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.testing.testkit.security.policy.MutableGrantStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;

import java.util.UUID;

/** Grants only the named catalog's lifecycle privileges for a SQL E2E scenario. */
public final class CatalogDdlGrantFixture {

    private CatalogDdlGrantFixture() {}

    public static void withCatalogLifecycleGrants(String principal,
                                                   String catalog, Runnable scenario) {
        withGrants(principal, catalog, scenario, Privilege.CREATE_CATALOG, Privilege.DROP_CATALOG);
    }

    public static void withCatalogRevisionGrants(String principal,
                                                 String catalog, Runnable scenario) {
        withGrants(principal, catalog, scenario, Privilege.CREATE_CATALOG,
                Privilege.DROP_CATALOG, Privilege.ALTER_CATALOG, Privilege.SELECT);
    }

    private static void withGrants(String principal, String catalog,
                                   Runnable scenario, Privilege... privileges) {
        var roles = new InMemoryRoleStore();
        String role = "e2e_catalog_" + UUID.randomUUID();
        roles.createRole(Role.of(role));
        try {
            roles.grantRoleToUser(UserRoleAssignment.of(principal, role));
            var grants = new MutableGrantStore();
            for (Privilege privilege : privileges) {
                grants.addGrant(PrivilegeGrant.of(role, privilege, "CATALOG", catalog, null, null, null));
            }
            SqlE2ETestBase.configureFeatureSecurity(E2eCurrentAuthority.authorization(grants, roles));
            scenario.run();
        } finally {
            roles.dropRole(role);
            SqlE2ETestBase.clearFeatureSecurity();
        }
    }
}
