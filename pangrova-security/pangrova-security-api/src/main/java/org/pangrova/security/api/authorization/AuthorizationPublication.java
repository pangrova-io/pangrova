package org.pangrova.security.api.authorization;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.security.api.exception.AccessDeniedException;

/**
 * Identifies the transaction order shared by authorization mutations and publication.
 * Matching this order never replaces a live permission check or a commit-time revision check.
 */
@Internal
public interface AuthorizationPublication {
    /** Providers that only observe current state cannot qualify a later publication. */
    interface Participant {
        default AuthorizationPublication authorizationPublication() {
            throw new AccessDeniedException("No shared authorization order for external media publication");
        }
    }

    /** Require the other participant to use this exact transaction order. */
    void requireSameOrder(AuthorizationPublication other);
}
