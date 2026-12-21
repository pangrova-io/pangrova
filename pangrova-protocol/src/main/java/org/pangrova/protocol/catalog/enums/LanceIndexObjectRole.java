package org.pangrova.protocol.catalog.enums;

import org.pangrova.common.api.annotation.Internal;

/** Physical purpose of an object in a staged Lance index publication. */
@Internal
public enum LanceIndexObjectRole {
    INDEX,
    MANIFEST,
    TRANSACTION
}
