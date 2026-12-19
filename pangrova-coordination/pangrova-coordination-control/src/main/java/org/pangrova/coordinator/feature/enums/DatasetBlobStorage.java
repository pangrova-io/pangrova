package org.pangrova.coordinator.feature.enums;

/** Storage routes with an authorized retained Dataset Blob reader. */
public enum DatasetBlobStorage {
    S3("s3://"),
    OSS("oss://");

    private final String prefix;

    DatasetBlobStorage(String prefix) { this.prefix = prefix; }

    /** Check the original pinned location before selecting a provider-specific read. */
    public boolean matches(String location) { return location.startsWith(prefix); }
}
