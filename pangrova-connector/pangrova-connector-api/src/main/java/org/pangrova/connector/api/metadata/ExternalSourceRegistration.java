package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Arrays;
import java.util.Objects;

/**
 * An observed exact external dataset version, not an accepted managed publication.
 * Registration/unregistration never confers authority to write, maintain or delete its objects.
 */
@Experimental
public record ExternalSourceRegistration(SourceTableKey key, String registrationId, String datasetUri,
        long version, byte[] schemaSha256, byte[] manifestSha256, byte[] payload, long originRevision) {
    private static final int MAX_PAYLOAD_BYTES = 4 * 1024 * 1024;

    public ExternalSourceRegistration {
        Objects.requireNonNull(key);
        if (registrationId == null || registrationId.isBlank() || datasetUri == null || datasetUri.isBlank()
                || version <= 0 || originRevision <= 0 || schemaSha256.length != 32 || manifestSha256.length != 32
                || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("Invalid exact external source registration");
        }
        schemaSha256 = schemaSha256.clone();
        manifestSha256 = manifestSha256.clone();
        payload = payload.clone();
    }

    @Override public byte[] schemaSha256() { return schemaSha256.clone(); }
    @Override public byte[] manifestSha256() { return manifestSha256.clone(); }
    @Override public byte[] payload() { return payload.clone(); }

    /** Exact replay identity, including the observed manifest and immutable format metadata. */
    public boolean sameRegistration(ExternalSourceRegistration other) {
        return other != null && key.equals(other.key) && registrationId.equals(other.registrationId)
                && datasetUri.equals(other.datasetUri) && version == other.version
                && originRevision == other.originRevision && Arrays.equals(schemaSha256, other.schemaSha256)
                && Arrays.equals(manifestSha256, other.manifestSha256) && Arrays.equals(payload, other.payload);
    }
}
