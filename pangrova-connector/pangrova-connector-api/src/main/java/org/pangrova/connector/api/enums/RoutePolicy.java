package org.pangrova.connector.api.enums;

/** Validation and standard Native binding requirements remain separate from backend qualification. */
public enum RoutePolicy {
    OUTSIDE_STANDARD_ROUTING,
    VALIDATE_ONLY,
    REQUIRE_STANDARD_BINDING
}
