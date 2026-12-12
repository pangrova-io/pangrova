package org.pangrova.common.enums;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Locale;
import java.util.Map;

/** Explicit CDC target semantics shared by a stream and an independently declared event table. */
@Experimental
public enum CdcTargetKind {
    BUSINESS_ROWS,
    EVENT_TABLE;

    public static final String PROPERTY = "cdc.target.kind";

    /** Absence preserves the ordinary business-table contract. */
    public static CdcTargetKind fromProperties(Map<String, String> properties) {
        String configured = properties.get(PROPERTY);
        if (configured == null) return BUSINESS_ROWS;
        try {
            return valueOf(configured.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(PROPERTY + " must be BUSINESS_ROWS or EVENT_TABLE", invalid);
        }
    }
}
