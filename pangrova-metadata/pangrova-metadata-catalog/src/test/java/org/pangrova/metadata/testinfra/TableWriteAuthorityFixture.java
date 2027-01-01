package org.pangrova.metadata.testinfra;

import org.pangrova.metadata.security.TableControlColumnMaskStore;
import org.pangrova.metadata.security.TableControlRowPolicyStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.authorization.deferred.DeferredAuthorization;
import org.pangrova.security.authorization.deferred.DeferredPolicyReader;
import org.pangrova.table.api.policy.TablePolicyAuthority;

import java.util.List;
import java.util.Set;

/** Evaluate the real security projections in the same view as the deferred permission check. */
public record TableWriteAuthorityFixture(TablePolicyAuthority tables, CatalogPolicyRecords policies, String target) {
    public synchronized void requireCurrent(String principal, DeferredAuthorizationScope scope) {
        var authority = new DeferredAuthorization<TableWriteAuthorityFixture, RuntimeException>(
                view -> {
                    if (!Thread.holdsLock(view)) throw new AssertionError("Unprotected policy view");
                },
                (view, user) -> "alice".equals(user) ? Set.of("reader") : Set.of(),
                (view, roles) -> roles.contains("reader")
                        ? List.of(PrivilegeGrant.of("reader", Privilege.ALL, "TABLE", "cat", "db", view.target(), null))
                        : List.of());
        authority.requireCurrent(this, principal, scope, (view, user, roles, permission) -> {
            var table = permission.table();
            var rows = new TableControlRowPolicyStore(view.tables(), view.policies());
            var masks = new TableControlColumnMaskStore(view.tables(), view.policies());
            return DeferredPolicyReader.render(user, roles, permission,
                    () -> rows.getPolicies(table.catalog(), table.schema(), table.table()),
                    () -> masks.getTableMasks(table.catalog(), table.schema(), table.table()));
        });
    }
}
