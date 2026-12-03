package org.pangrova.common.enums;

import org.pangrova.common.api.annotation.Internal;

/** Canonical, issued Stage destination publication semantics, never inferred from an object URI. */
@Internal
public enum StagePublicationMode {
    GOVERNED_CONTENT,
    EXACT_VERSIONED
}
