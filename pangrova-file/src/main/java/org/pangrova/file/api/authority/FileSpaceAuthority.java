package org.pangrova.file.api.authority;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.security.api.authorization.AuthorizationPublication;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.function.Supplier;

/** Current tenant projection and an authority read boundary covering complete ticket issuance. */
@Internal
public interface FileSpaceAuthority extends AuthorizationPublication.Participant {
    /** Holds the shared authorization gate until the supplied issuance operation has returned. */
    <T> T read(Supplier<T> operation);

    /** Resolves exact active membership and namespace; authentication claims cannot invent membership. */
    UserIdentity resolve(UserIdentity authenticated, FileSpace space);

    /**
     * Recheck the exact resolved subject inside the original read boundary
     * immediately before signing. Transactional authorities hold their
     * shared lock throughout this check. A time-bounded authority must also
     * require its original observation to remain live without refreshing it.
     */
    default void requireCurrentSubject(UserIdentity selected, FileSpace space) {
        if (selected == null || !selected.equals(resolve(selected, space))) {
            throw new AccessDeniedException("File subject changed before ticket signing");
        }
    }
}
