package org.pangrova.protocol.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.PreparedSourceObject;

/** Original wire shape shared by existing winner consumers, independent of catalog persistence. */
@Internal
public final class SourceWinnerWireShape {
    private SourceWinnerWireShape() { }

    /** Existing S3 and local publication must not silently discard a typed revision. */
    public static void requireLegacy(LanceTransactionReference original) {
        if (original.hasExactRevision()) {
            throw new IllegalArgumentException("Typed source winner reference is not qualified in the existing cohort");
        }
    }

    /** Existing joined preparation and cleanup retain their original proof bytes. */
    public static void requireLegacy(PreparedSourceObject object) {
        if (object.hasExactRevision()) {
            throw new IllegalArgumentException("Typed source winner proof is not qualified in the existing cohort");
        }
    }

}
