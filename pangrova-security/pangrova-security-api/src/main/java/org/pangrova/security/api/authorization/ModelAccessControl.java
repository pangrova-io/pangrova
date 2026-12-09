package org.pangrova.security.api.authorization;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

/** Authorization for the account-scoped governed AI models named in a worker inventory. */
@Experimental
public interface ModelAccessControl {

    /** Deny by default: an unimplemented provider cannot leave model invocation unrestricted. */
    default void checkCanUseModel(UserIdentity user, String modelName) {
        throw new AccessDeniedException("USAGE_MODEL is required on model '" + modelName + "'");
    }

    /** Deny by default: usage never authorizes changing the model definition. */
    default void checkCanManageModel(UserIdentity user, String modelName) {
        throw new AccessDeniedException("MANAGE_MODEL is required on model '" + modelName + "'");
    }
}
