package org.pangrova.file.api.access;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.filesystem.api.object.FileDeleteCondition;

/** Deletes one object through a Worker with the grant's signed descriptor. */
@FunctionalInterface
@Experimental
public interface FileDeletionClient {

    /** Deletes the exact granted path under the identity observed during listing. */
    void delete(FileAccessGrant grant, FileDeleteCondition condition);
}
