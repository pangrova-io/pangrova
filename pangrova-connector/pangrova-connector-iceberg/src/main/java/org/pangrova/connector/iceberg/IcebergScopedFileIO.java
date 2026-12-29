package org.pangrova.connector.iceberg;

import org.apache.iceberg.aliyun.oss.OSSFileIO;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.filesystem.oss.blob.OssV1SdkClients;
import org.pangrova.filesystem.s3.object.S3SdkClients;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;

import java.util.Map;
import java.util.stream.StreamSupport;

/**
 * One warehouse-scoped Iceberg FileIO for official S3/OSS SDK IO.
 * The shared filesystem provider owns listing; Iceberg retains its format-level
 * IO and logical deletion semantics. This does not qualify Native execution or
 * exact physical version reclamation for either provider.
 */
final class IcebergScopedFileIO implements DelegateFileIO {
    private static final long serialVersionUID = 1L;
    private static final String S3_PREFIX = "native.storage.s3.";
    private static final String OSS_PREFIX = "native.storage.oss.";
    private static final Map<String, String> S3_FILE_IO_OPTIONS = Map.of(
            "s3.crt.enabled", "false", "s3.analytics-accelerator.enabled", "false");

    private final String scheme;
    private final String warehouse;
    private final FileIO delegate;
    private final IcebergObjectListing listing;
    private final Map<String, String> properties;

    private IcebergScopedFileIO(String scheme, String warehouse, FileIO delegate,
            IcebergObjectListing listing, Map<String, String> properties) {
        this.scheme = scheme;
        this.warehouse = warehouse;
        this.delegate = delegate;
        this.listing = listing;
        this.properties = properties;
    }

    static boolean isS3(Map<String, String> properties) {
        return properties.getOrDefault("warehouse", "").startsWith("s3://");
    }

    static boolean isOss(Map<String, String> properties) {
        return properties.getOrDefault("warehouse", "").startsWith("oss://");
    }

    static boolean isScoped(Map<String, String> properties) {
        return isS3(properties) || isOss(properties);
    }

    static void validate(Map<String, String> properties) {
        if (isOss(properties)) {
            validateOss(properties);
        } else {
            validateS3(properties);
        }
    }

    private static void validateS3(Map<String, String> properties) {
        String warehouse = properties.getOrDefault("warehouse", "");
        if (warehouse.startsWith("s3a:") || warehouse.startsWith("s3n:") || warehouse.startsWith("oss:")) {
            throw new IllegalArgumentException("Iceberg S3 storage requires a canonical s3:// warehouse");
        }
        if (!isS3(properties)) {
            if (properties.keySet().stream().anyMatch(key -> key.startsWith("s3.") || key.startsWith("fs.s3")
                    || key.startsWith(S3_PREFIX))
                    || properties.getOrDefault("io-impl", "").contains("S3FileIO")) {
                throw new IllegalArgumentException("Iceberg S3 requires an explicit scoped warehouse");
            }
            return;
        }
        boolean managed = "meta".equals(properties.get("type"));
        if (!managed && !"jdbc".equals(properties.get("type")) || properties.containsKey("catalog-impl")) {
            throw new IllegalArgumentException("Scoped Iceberg S3 requires an explicit JDBC or managed Meta catalog");
        }
        if (managed && (properties.containsKey("uri") || properties.keySet().stream().anyMatch(
                key -> key.startsWith("jdbc.") || key.startsWith(OSS_PREFIX) || key.startsWith("fs.oss")
                        || key.startsWith("oss.") || key.startsWith("aliyun.")))) {
            throw new IllegalArgumentException("Managed Iceberg S3 cannot mix catalog or storage authorities");
        }
        if (properties.keySet().stream().anyMatch(IcebergScopedFileIO::alternateS3Storage)) {
            throw new IllegalArgumentException("Scoped Iceberg S3 accepts only native.storage.s3 configuration");
        }
        StorageObjectScope.canonical("s3", warehouse);
        CatalogStorageRoutingContract.requireS3Routing(properties);
        require(properties, S3_PREFIX + "access-key", "Missing required Iceberg storage property: ");
        require(properties, S3_PREFIX + "secret-key", "Missing required Iceberg storage property: ");
    }

    private static boolean alternateS3Storage(String key) {
        return key.equals("io-impl") || key.startsWith("s3.") || key.startsWith("fs.s3")
                || key.startsWith("client.") || key.startsWith("aws.");
    }

    private static void validateOss(Map<String, String> properties) {
        StorageObjectScope.canonical("oss", require(properties, "warehouse", "Missing scoped Iceberg OSS setting: "));
        boolean managed = "meta".equals(properties.get("type"));
        if (!managed && !"jdbc".equals(properties.get("type")) || properties.containsKey("catalog-impl")) {
            throw new IllegalArgumentException("Scoped Iceberg OSS requires an explicit JDBC catalog or managed Meta");
        }
        if (managed && (properties.containsKey("uri") || properties.keySet().stream()
                .anyMatch(key -> key.startsWith("jdbc.")))) {
            throw new IllegalArgumentException("Managed Iceberg OSS cannot mix catalog authorities");
        }
        if (properties.keySet().stream().anyMatch(IcebergScopedFileIO::alternateOssStorage)) {
            throw new IllegalArgumentException("Scoped Iceberg OSS accepts only native.storage.oss configuration");
        }
        CatalogStorageRoutingContract.requireOssRouting(properties);
        require(properties, OSS_PREFIX + "access-key", "Missing scoped Iceberg OSS setting: ");
        require(properties, OSS_PREFIX + "secret-key", "Missing scoped Iceberg OSS setting: ");
    }

    private static boolean alternateOssStorage(String key) {
        return key.equals("io-impl") || key.startsWith("oss.") || key.startsWith("fs.oss")
                || key.startsWith("s3.") || key.startsWith("fs.s3") || key.startsWith("client.")
                || key.startsWith("aws.") || key.startsWith("aliyun.")
                || (key.startsWith("native.storage.") && !key.startsWith(OSS_PREFIX));
    }

    static IcebergScopedFileIO create(Map<String, String> properties) {
        if (!"jdbc".equals(properties.get("type"))) {
            throw new IllegalArgumentException("Ordinary scoped Iceberg requires JDBC");
        }
        return open(properties);
    }

    /** Only a verified managed catalog may select the scoped SDK metadata route. */
    static IcebergScopedFileIO managed(Map<String, String> properties, ManagedTableCatalogAuthority authority) {
        if (authority == null || !"meta".equals(properties.get("type")) || !isScoped(properties)) {
            throw new IllegalArgumentException("Managed Iceberg requires explicit Meta storage and authority");
        }
        return open(properties);
    }

    private static IcebergScopedFileIO open(Map<String, String> properties) {
        validate(properties);
        if (!isScoped(properties)) {
            throw new IllegalArgumentException("Expected a scoped Iceberg object store");
        }
        if (isS3(properties)) {
            String warehouse = StorageObjectScope.canonical("s3", properties.get("warehouse"))
                    .toASCIIString().replaceAll("/+$", "");
            var profile = IcebergStorageProfile.from(warehouse, StorageType.S3, properties);
            var settings = S3SdkClients.explicit(profile);
            var sdk = new S3FileIO(settings::sync, settings::async);
            try {
                sdk.initialize(S3_FILE_IO_OPTIONS);
                return new IcebergScopedFileIO("s3", warehouse, sdk,
                        new IcebergObjectListing(warehouse, profile), S3_FILE_IO_OPTIONS);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, sdk);
                throw failure;
            }
        }
        String warehouse = StorageObjectScope.canonical("oss", properties.get("warehouse")).toString();
        var profile = IcebergStorageProfile.from(warehouse, StorageType.OSS, properties);
        var settings = OssV1SdkClients.explicit(profile);
        var sdk = new OSSFileIO(settings::open);
        try {
            // The pinned OSSFileIO.initialize() replaces the supplied client
            // factory. The explicit V4 supplier must remain its only authority.
            return new IcebergScopedFileIO("oss", warehouse, sdk,
                    new IcebergObjectListing(warehouse, profile), Map.of());
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, sdk);
            throw failure;
        }
    }

    @Override public InputFile newInputFile(String path) { return delegate.newInputFile(object(path)); }

    @Override public InputFile newInputFile(String path, long length) {
        return delegate.newInputFile(object(path), length);
    }

    @Override public OutputFile newOutputFile(String path) { return delegate.newOutputFile(object(path)); }
    @Override public void deleteFile(String path) { delegate.deleteFile(object(path)); }

    @Override
    public void deleteFiles(Iterable<String> paths) {
        if (delegate instanceof SupportsBulkOperations bulk) {
            bulk.deleteFiles(() -> StreamSupport.stream(paths.spliterator(), false).map(this::object).iterator());
        } else {
            paths.forEach(this::deleteFile);
        }
    }

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
        return listing.list(directory(prefix));
    }

    @Override
    public void deletePrefix(String prefix) {
        String selected = directory(prefix);
        if (selected.equals(directory(warehouse))) {
            throw new IllegalArgumentException("Iceberg " + scheme.toUpperCase(java.util.Locale.ROOT)
                    + " cannot delete its entire catalog warehouse");
        }
        // Format-level logical deletion is not exact backend-version reclamation.
        deleteFiles(() -> StreamSupport.stream(listPrefix(selected).spliterator(), false)
                .map(FileInfo::location).iterator());
    }

    @Override public Map<String, String> properties() { return properties; }

    @Override
    public void initialize(Map<String, String> ignored) {
        if ("oss".equals(scheme)) {
            throw new IllegalStateException("Scoped Iceberg OSS authority cannot be replaced");
        }
        // S3 initialization was completed once on the explicitly supplied SDK.
    }

    @Override
    public void close() {
        ResourceCloser.closeAll(null, listing::close, delegate::close);
    }

    private String object(String path) {
        return StorageObjectScope.object(scheme, warehouse, path);
    }

    private String directory(String path) {
        return StorageObjectScope.directory(scheme, warehouse, path);
    }

    private static String require(Map<String, String> config, String key, String message) {
        String value = config.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(message + key);
        }
        return value;
    }
}
