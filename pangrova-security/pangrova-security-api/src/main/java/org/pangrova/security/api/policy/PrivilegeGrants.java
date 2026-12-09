package org.pangrova.security.api.policy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.security.api.enums.Privilege;

import java.util.Collection;

/**
 * Evaluates one privilege decision against a grant set, so every plane that has to answer
 * "does this principal hold it" reaches the same answer from the same rule.
 *
 * <p>Callers supply the grants; this class never resolves roles or opens a transaction. A plane
 * that resolves its own current grant set still owns that freshness requirement.</p>
 */
@Internal
public final class PrivilegeGrants {

    private PrivilegeGrants() {
        // static utility
    }

    /** True when one grant carries a privilege implying {@code required} and names {@code modelName}. */
    public static boolean coversModel(Collection<PrivilegeGrant> grants, String modelName, Privilege required) {
        for (PrivilegeGrant grant : grants) {
            if (grant.privilege().implies(required) && grant.coversModel(modelName)) {
                return true;
            }
        }
        return false;
    }
}
