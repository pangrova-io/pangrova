package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/** One observed identity for the object being deleted. A listing ETag is never a version identifier. */
@Experimental
public record FileDeleteCondition(String expectedVersion, String listedEtag) {
    public FileDeleteCondition {
        if ((expectedVersion == null) == (listedEtag == null)
                || (expectedVersion != null ? expectedVersion : listedEtag).isBlank()) {
            throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                    "Delete requires exactly one nonblank version or listing ETag");
        }
    }

    /** Preserve a provider's explicit version, including the LOCAL content validator. */
    public static FileDeleteCondition fromListing(FileStat file) {
        if (file.providerVersion() != null) {
            return new FileDeleteCondition(file.providerVersion(), null);
        }
        return new FileDeleteCondition(null, file.etag());
    }
}
