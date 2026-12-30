package org.pangrova.testing.integration.e2e;

import org.pangrova.scheduler.api.resource.SpillBudget;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.MutableGrantStore;

/** Isolated connector test identities. Durable SQL privileges are exercised on the signed Meta host. */
final class E2eCurrentAuthority {
    private E2eCurrentAuthority() {}

    static AccessControl connectorPrivileges(String... principals) {
        var roles = new InMemoryRoleStore();
        var grants = new MutableGrantStore();
        String role = "connector_reader_writer";
        roles.createRole(Role.of(role));
        for (String principal : principals) roles.grantRoleToUser(UserRoleAssignment.of(principal, role));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.ALL, "TABLE", "*", "*", "*", null));
        return authorization(grants, roles);
    }

    static AccessControl authorization(MutableGrantStore grants, InMemoryRoleStore roles) {
        var tables = SqlE2ETestBase.metadataBootstrap.catalogRegistry().tableGovernance();
        var records = SqlE2ETestBase.connectorPolicies();
        return new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(new org.pangrova.metadata.security.TableControlRowPolicyStore(tables, records)),
                new ColumnMaskingProcessor(new org.pangrova.metadata.security.TableControlColumnMaskStore(tables, records)));
    }

    static SpillBudget configuredSpillBudget(long bytes) {
        return org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain.buildBootstrapConfig(
                org.pangrova.config.PangrovaConfiguration.fromYaml(java.util.Map.of(
                        "coordinator.task.spill.max-bytes", Long.toString(bytes)))).spillBudget();
    }
}
