package org.pangrova.file.api.profile;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.security.api.authorization.AuthorizationPublication;

import java.util.Optional;

/** Reads the current immutable profile definition for File authorization. */
@Experimental
public interface CurrentStorageProfile extends AuthorizationPublication.Participant {
    /** Returns the exact current immutable definition and its durable identity. */
    Optional<StorageProfileRevision> getCurrentRevision(String name);
}
