package org.pangrova.server.bootstrap.enums;

import java.util.Optional;

/** Signed external-metadata cohort and its independently installed connector and storage provider. */
public enum ExternalMetadataReleaseCohort {
    ICEBERG_S3("iceberg", "S3", TrustedReleaseRole.ICEBERG_EXTERNAL_METADATA),
    PAIMON_S3("paimon", "S3", TrustedReleaseRole.PAIMON_EXTERNAL_METADATA),
    ICEBERG_OSS("iceberg", "OSS", TrustedReleaseRole.ICEBERG_OSS_EXTERNAL_METADATA),
    PAIMON_OSS("paimon", "OSS", TrustedReleaseRole.PAIMON_OSS_EXTERNAL_METADATA);

    private final String provider;
    private final String storage;
    private final TrustedReleaseRole role;

    ExternalMetadataReleaseCohort(String provider, String storage, TrustedReleaseRole role) {
        this.provider = provider;
        this.storage = storage;
        this.role = role;
    }

    public String provider() { return provider; }

    public String storage() { return storage; }

    public TrustedReleaseRole role() { return role; }

    /** Finds the external storage cohort covered by this signed role. */
    public static Optional<ExternalMetadataReleaseCohort> forRole(TrustedReleaseRole role) {
        for (var cohort : values()) {
            if (cohort.role == role) return Optional.of(cohort);
        }
        return Optional.empty();
    }
}
