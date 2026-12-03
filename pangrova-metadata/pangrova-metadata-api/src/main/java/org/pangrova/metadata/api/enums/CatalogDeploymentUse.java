package org.pangrova.metadata.api.enums;

import org.pangrova.common.api.annotation.Internal;

/** The immutable deployment use chosen at declaration, independent of catalog type or lifecycle. */
@Internal
public enum CatalogDeploymentUse {
    SERVING,
    PRIVATE_RETAINED_METADATA
}
