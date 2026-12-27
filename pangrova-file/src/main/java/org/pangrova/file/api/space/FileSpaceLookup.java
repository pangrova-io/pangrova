package org.pangrova.file.api.space;

import org.pangrova.file.api.enums.FileSpaceType;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.security.api.authorization.AuthorizationPublication;

import java.util.Optional;
import java.util.UUID;

/** Resolves an exact file namespace identity or qualified name. */
@Experimental
public interface FileSpaceLookup extends AuthorizationPublication.Participant {
    /** Looks up an immutable namespace identity; dropped IDs never resolve to replacements. */
    Optional<FileSpace> find(UUID id);

    /** Looks up one space. */
    Optional<FileSpace> find(FileSpaceType type, String catalog, String schema, String name);
}
