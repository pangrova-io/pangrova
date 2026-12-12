package org.pangrova.protocol.catalog.enums;

import org.pangrova.common.api.annotation.Internal;

/** Operation established by a decoded Lance index command. */
@Internal
public enum LanceIndexCommandOperation {
    PREPARE,
    MEMBER,
    OBSERVE,
    RETIRE
}
