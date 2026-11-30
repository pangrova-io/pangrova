package org.pangrova.common.enums;

import org.pangrova.common.api.annotation.Experimental;

import java.net.URI;
import java.util.Locale;

/** Immutable object-store route addressing, distinct from the provider or its credentials. */
@Experimental
public enum StorageAddressingMode {
    VIRTUAL_HOSTED("virtual-hosted"),
    PATH_STYLE("path-style"),
    CNAME("cname");

    public static final String OPTION = "addressing-mode";
    private static final int MAX_DNS_NAME_LENGTH = 253;
    private static final int MAX_PORT = 65535;
    private final String literal;

    StorageAddressingMode(String literal) {
        this.literal = literal;
    }

    public String literal() { return literal; }

    public boolean pathStyle() { return this == PATH_STYLE; }

    public static StorageAddressingMode legacy(boolean pathStyle) {
        return pathStyle ? PATH_STYLE : VIRTUAL_HOSTED;
    }

    /** The old flag is retained on the wire and must agree with any explicitly selected mode. */
    public static StorageAddressingMode resolve(StorageType provider, boolean pathStyle, String explicit) {
        if (explicit == null) return legacy(pathStyle);
        for (var mode : values()) {
            if (mode.literal.equals(explicit)) {
                if (mode.pathStyle() != pathStyle || (mode == CNAME && provider != StorageType.OSS)) {
                    throw new IllegalArgumentException("Conflicting object storage addressing settings");
                }
                return mode;
            }
        }
        throw new IllegalArgumentException("Unsupported object storage addressing mode");
    }

    /** CNAME is a literal bucket-bound HTTPS DNS origin, never an IP/path-style alias. */
    public void requireOrigin(URI endpoint) {
        if (this != CNAME) return;
        if (!"https".equals(endpoint.getScheme()) || !isDnsOrigin(endpoint.getHost())
                || endpoint.getRawUserInfo() != null || endpoint.getRawQuery() != null
                || endpoint.getRawFragment() != null || !endpoint.getRawPath().isEmpty()
                || endpoint.getPort() == 0 || endpoint.getPort() > MAX_PORT) {
            throw new IllegalArgumentException("OSS CNAME requires a literal HTTPS DNS origin");
        }
        for (String label : endpoint.getHost().split("[.]", -1)) {
            if (!label.matches("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")) {
                throw new IllegalArgumentException("Invalid OSS CNAME DNS origin");
            }
        }
    }

    private static boolean isDnsOrigin(String host) {
        return host != null && host.length() <= MAX_DNS_NAME_LENGTH && host.contains(".")
                && host.equals(host.toLowerCase(Locale.ROOT)) && !host.matches("[0-9.]+");
    }
}
