package org.pangrova.security.authorization.deferred;

import org.pangrova.security.api.exception.AuthorizationDeniedException;
import java.util.Objects;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;

import java.util.List;
import java.util.Set;

/** Checks all deferred permissions against one borrowed authority view. */
public final class DeferredAuthorization<V, E extends Exception> {
    @FunctionalInterface
    public interface Guard<V, E extends Exception> {
        void lockPublication(V view) throws E;
    }

    @FunctionalInterface
    public interface Roles<V, E extends Exception> {
        Set<String> requireCurrentRoles(V view, String principal) throws E;
    }

    @FunctionalInterface
    public interface Grants<V, E extends Exception> {
        List<PrivilegeGrant> readRoleGrants(V view, Set<String> roles) throws E;
    }

    private final Guard<V, E> publicationLock;
    private final Roles<V, E> currentRoles;
    private final Grants<V, E> currentGrants;

    /** Borrows thread-safe backend collaborators; the caller retains view ownership. */
    public DeferredAuthorization(Guard<V, E> publicationLock,
            Roles<V, E> currentRoles, Grants<V, E> currentGrants) {
        this.publicationLock = Objects.requireNonNull(publicationLock, "publicationLock");
        this.currentRoles = Objects.requireNonNull(currentRoles, "currentRoles");
        this.currentGrants = Objects.requireNonNull(currentGrants, "currentGrants");
    }

    /** Metadata owners must provide their stable-identity policy projection on the same transaction. */
    public Set<String> requireCurrent(V view, String principal, DeferredAuthorizationScope scope,
            PolicyObserver<V, E> observer) throws E {
        if (principal == null || principal.isBlank()) {
            throw new AuthorizationDeniedException("Deferred work requires its real authenticated subject");
        }
        publicationLock.lockPublication(view);
        Set<String> roles = currentRoles.requireCurrentRoles(view, principal);
        List<PrivilegeGrant> grants = currentGrants.readRoleGrants(view, roles);
        for (TablePermission permission : scope.permissions()) {
            requirePermission(grants, permission);
            if (permission.readMode() != AuthorizedReadMode.NONE) {
                requireCurrentPolicy(view, principal, roles, permission, observer);
            }
        }
        return roles;
    }

    /** Re-checks a single raw SELECT without granting or requiring a write permission. */
    public Set<String> requireRawSelect(V view, String principal, TablePermission permission,
            PolicyObserver<V, E> observer) throws E {
        if (principal == null || principal.isBlank() || permission.privilege() != Privilege.SELECT
                || permission.readMode() != AuthorizedReadMode.RAW_READ || permission.columns().isEmpty()) {
            throw new AuthorizationDeniedException("Raw artifact reads require an exact authenticated SELECT");
        }
        publicationLock.lockPublication(view);
        Set<String> roles = currentRoles.requireCurrentRoles(view, principal);
        requirePermission(currentGrants.readRoleGrants(view, roles), permission);
        requireCurrentPolicy(view, principal, roles, permission, observer);
        return roles;
    }

    private static void requirePermission(List<PrivilegeGrant> grants, TablePermission permission) {
        var table = permission.table();
        var matching = grants.stream().filter(grant -> grant.privilege().implies(permission.privilege())).toList();
        boolean allowed = permission.privilege() == Privilege.SELECT
                ? permission.columns().stream().allMatch(column -> matching.stream().anyMatch(grant ->
                        grant.coversColumn(table.catalog(), table.schema(), table.table(), column)))
                : matching.stream().anyMatch(grant ->
                        grant.coversTable(table.catalog(), table.schema(), table.table()));
        if (!allowed) {
            throw new AuthorizationDeniedException("Current deferred permission was revoked for " + table);
        }
    }

    private void requireCurrentPolicy(V view, String principal, Set<String> roles,
            TablePermission permission, PolicyObserver<V, E> observer) throws E {
        var current = observer.observe(view, principal, roles, permission);
        if (permission.readMode() == AuthorizedReadMode.RAW_READ) {
            if (current.rowFilter().isPresent()
                    || current.columnMasks().values().stream().anyMatch(java.util.Optional::isPresent)) {
                throw new AuthorizationDeniedException(
                        "Raw artifact reads cannot bypass current row or column policies");
            }
        } else if (!current.equals(permission.observedPolicy())) {
            throw new AuthorizationDeniedException(
                    "Deferred policy content changed; cancel and securely recompile the materialization");
        }
    }

    @FunctionalInterface
    public interface PolicyObserver<V, E extends Exception> {
        DeferredAuthorizationScope.PolicySnapshot observe(V view, String principal, Set<String> roles,
                TablePermission permission) throws E;
    }
}
