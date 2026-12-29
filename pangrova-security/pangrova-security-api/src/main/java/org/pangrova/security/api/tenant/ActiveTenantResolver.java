package org.pangrova.security.api.tenant;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.security.api.identity.UserIdentity;

/**
 * Resolves one authenticated principal to a current active tenant.
 * Missing, ambiguous or stale membership and conflicting identity claims must fail.
 * The selected ID grants no privileges and implies no placement, quota or role.
 */
@Experimental
@FunctionalInterface
public interface ActiveTenantResolver {
    String requireActiveTenant(UserIdentity user);
}
