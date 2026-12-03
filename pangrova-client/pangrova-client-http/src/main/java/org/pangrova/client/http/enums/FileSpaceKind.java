package org.pangrova.client.http.enums;

/** Logical Stage and Volume routing names for the FILE client. */
public enum FileSpaceKind {
    STAGE("stages"), VOLUME("volumes");

    private final String route;

    FileSpaceKind(String route) {
        this.route = route;
    }

    public String wireName() {
        return route;
    }

    /** Decodes the canonical FILE space route name. */
    public static FileSpaceKind fromWire(String name) {
        for (FileSpaceKind kind : values()) {
            if (kind.wireName().equals(name)) return kind;
        }
        throw new IllegalArgumentException("Unknown FILE space kind");
    }
}
