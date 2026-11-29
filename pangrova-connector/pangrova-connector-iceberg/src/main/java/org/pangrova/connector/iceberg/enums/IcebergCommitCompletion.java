package org.pangrova.connector.iceberg.enums;

import org.pangrova.common.api.annotation.Internal;

/** Evidence used to establish an Iceberg commit outcome. */
@Internal
public enum IcebergCommitCompletion {
    TASK_COMPLETED,
    VERIFIED_AFTER_TIMEOUT
}
