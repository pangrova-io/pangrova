package org.pangrova.connector.iceberg;

import org.apache.iceberg.aliyun.oss.OSSFileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.oss.blob.OssV1SdkClients;

import java.util.Map;

/** Scoped official SDK metadata candidate; Native OSS qualification is separately gated. */
final class IcebergOssStorage implements DelegateFileIO {
    private static final long serialVersionUID = 1L;
    private static final String PROVIDER = "oss";
    private static final String PREFIX = "native.storage.oss.";

    private final String warehouse;
    private final OSSFileIO delegate;
    private final IcebergObjectListing listing;

    private IcebergOssStorage(String warehouse, OSSFileIO delegate, IcebergObjectListing listing) {
        this.warehouse = warehouse;
        this.listing = listing;
        // The pinned Iceberg OSSFileIO.initialize() replaces a supplied
        // client factory. Never invoke it: this explicit V4 supplier is the
        // only storage authority for Iceberg metadata.
        this.delegate = delegate;
    }

    static boolean isOss(Map<String, String> properties) {
        return properties.getOrDefault("warehouse", "").startsWith("oss://");
    }

    static IcebergOssStorage create(Map<String, String> properties) {
        validate(properties);
        String warehouse = StorageObjectScope.canonical(PROVIDER, require(properties, "warehouse")).toString();
        var profile = IcebergStorageProfile.from(warehouse, StorageType.OSS, properties);
        var settings = OssV1SdkClients.explicit(profile);
        var sdk = new OSSFileIO(settings::open);
        try {
            return new IcebergOssStorage(warehouse, sdk, new IcebergObjectListing(warehouse, profile));
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, sdk);
            throw failure;
        }
    }

    static void validate(Map<String, String> properties) {
        StorageObjectScope.canonical(PROVIDER, require(properties, "warehouse"));
        if (!"jdbc".equals(properties.get("type")) || properties.containsKey("catalog-impl")) {
            throw new IllegalArgumentException("Scoped Iceberg OSS metadata currently requires JDBC catalog");
        }
        if (properties.keySet().stream().anyMatch(IcebergOssStorage::alternateStorage)) {
            throw new IllegalArgumentException("Scoped Iceberg OSS accepts only native.storage.oss configuration");
        }
        CatalogStorageRoutingContract.requireOssRouting(properties);
        require(properties, PREFIX + "access-key");
        require(properties, PREFIX + "secret-key");
    }

    private static boolean alternateStorage(String key) {
        return key.equals("io-impl") || key.startsWith("oss.") || key.startsWith("fs.oss")
                || key.startsWith("s3.") || key.startsWith("fs.s3") || key.startsWith("client.")
                || key.startsWith("aws.") || key.startsWith("aliyun.")
                || (key.startsWith("native.storage.") && !key.startsWith(PREFIX));
    }

    @Override public InputFile newInputFile(String path) { return delegate.newInputFile(object(path)); }
    @Override public InputFile newInputFile(String path, long length) {
        return delegate.newInputFile(object(path), length);
    }
    @Override public OutputFile newOutputFile(String path) { return delegate.newOutputFile(object(path)); }
    @Override public void deleteFile(String path) { delegate.deleteFile(object(path)); }

    @Override
    public void deleteFiles(Iterable<String> paths) {
        paths.forEach(this::deleteFile);
    }

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
        return listing.list(prefix);
    }

    @Override
    public void deletePrefix(String prefix) {
        String directory = StorageObjectScope.directory(PROVIDER, warehouse, prefix);
        if (directory.equals(StorageObjectScope.directory(PROVIDER, warehouse, warehouse))) {
            throw new IllegalArgumentException("Iceberg OSS cannot delete its entire catalog warehouse");
        }
        // Format-level logical deletion, not a backend-version reclaim receipt.
        listPrefix(directory).forEach(file -> deleteFile(file.location()));
    }

    @Override public Map<String, String> properties() { return Map.of(); }

    @Override
    public void initialize(Map<String, String> ignored) {
        throw new IllegalStateException("Scoped Iceberg OSS authority cannot be replaced");
    }

    private String object(String path) {
        return StorageObjectScope.object(PROVIDER, warehouse, path);
    }

    @Override
    public void close() {
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, listing::close, delegate::close);
    }

    private static String require(Map<String, String> config, String key) {
        String value = config.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing scoped Iceberg OSS setting: " + key);
        }
        return value;
    }

}
