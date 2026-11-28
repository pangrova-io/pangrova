package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Whether the consumer can execute byte ranges independently within one data object. */
@Experimental
public enum FileGranularity {
    WHOLE_OBJECT,
    BYTE_RANGES
}
