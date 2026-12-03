package org.pangrova.client.http.enums;

/** Purpose of the provider-issued FILE URL. */
public enum ProviderUrlMode {
    READ("presigned-read"), WRITE("presigned-write");

    private final String wire;

    ProviderUrlMode(String wire) {
        this.wire = wire;
    }

    public String wire() {
        return wire;
    }
}
