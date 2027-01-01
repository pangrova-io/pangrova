package org.pangrova.testing.testkit.security.policy;

import org.pangrova.persistence.security.api.policy.GrantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Mutable grant fixture for checking live authority changes across asynchronous test boundaries. */
public final class MutableGrantStore implements GrantStore {
    private final List<PrivilegeGrant> grants = new ArrayList<>();

    @Override
    public synchronized List<PrivilegeGrant> listGrants() {
        return List.copyOf(grants);
    }

    @Override
    public synchronized List<PrivilegeGrant> listGrantsForRoles(Set<String> roleNames) {
        return grants.stream().filter(g -> roleNames.contains(g.roleName())).toList();
    }

    @Override
    public synchronized void addGrant(PrivilegeGrant grant) {
        Objects.requireNonNull(grant);
        if (grants.contains(grant) || grant.id() != null && grants.stream().anyMatch(g -> grant.id().equals(g.id()))) {
            throw new IllegalStateException("Duplicate fixture grant");
        }
        grants.add(grant);
    }

    @Override
    public synchronized boolean revokeGrant(String id) {
        Objects.requireNonNull(id);
        return grants.removeIf(grant -> id.equals(grant.id()));
    }

    @Override
    public synchronized int revokeGrants(String role, Privilege privilege, String catalog, String schema, String table) {
        int before = grants.size();
        grants.removeIf(g -> g.roleName().equals(role) && g.privilege() == privilege
                && Objects.equals(g.catalog(), catalog) && Objects.equals(g.schema(), schema)
                && Objects.equals(g.table(), table));
        return before - grants.size();
    }
}
