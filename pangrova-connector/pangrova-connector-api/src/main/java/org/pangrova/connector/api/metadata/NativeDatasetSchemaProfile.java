package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

/** Explicit immutable Native schema semantics, separate from write permission or publication. */
@Experimental
public enum NativeDatasetSchemaProfile {
    STANDARD,
    REALTIME_EVENT,
    ORDINARY_VECTOR
}
