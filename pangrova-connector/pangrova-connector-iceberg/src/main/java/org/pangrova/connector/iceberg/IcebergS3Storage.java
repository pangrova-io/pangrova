package org.pangrova.connector.iceberg;

import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.CatalogObjectScope;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.s3.object.S3SdkClients;

import java.net.URI;
import java.util.Map;
import java.util.stream.StreamSupport;

/** SDK S3 IO uses only the catalog's explicit Native storage authority and warehouse directory. */
final class IcebergS3Storage implements DelegateFileIO {
    private static final long serialVersionUID = 1L;
    private static final String PREFIX = "native.storage.s3.";
    private static final Map<String, String> FILE_IO_OPTIONS = Map.of(
            "s3.crt.enabled", "false", "s3.analytics-accelerator.enabled", "false");
    private final String warehouse;
    private final S3FileIO delegate;
    private final IcebergObjectListing listing;

    private IcebergS3Storage(String warehouse, S3FileIO delegate, IcebergObjectListing listing) {
        this.warehouse = warehouse;
        this.delegate = delegate;
        this.listing = listing;
    }

    static boolean isS3(Map<String, String> properties) {
        return properties.getOrDefault("warehouse", "").startsWith("s3://");
    }

    static void validate(Map<String, String> properties) {
        String warehouse = properties.getOrDefault("warehouse", "");
        if (warehouse.startsWith("s3a:") || warehouse.startsWith("s3n:") || warehouse.startsWith("oss:")) {
            throw new IllegalArgumentException("Iceberg S3 storage requires a canonical s3:// warehouse");
        }
        if (!isS3(properties)) {
            if (properties.keySet().stream().anyMatch(key -> key.startsWith("s3.") || key.startsWith("fs.s3")
                    || key.startsWith(PREFIX))
                    || properties.getOrDefault("io-impl", "").contains("S3FileIO")) {
                throw new IllegalArgumentException("Iceberg S3 requires an explicit scoped JDBC warehouse");
            }
            return;
        }
        if (!"jdbc".equals(properties.get("type")) || properties.containsKey("catalog-impl")) {
            throw new IllegalArgumentException("Scoped Iceberg S3 currently requires the JDBC catalog");
        }
        if (properties.keySet().stream().anyMatch(IcebergS3Storage::isAlternateFileIO)) {
            throw new IllegalArgumentException("Scoped Iceberg S3 accepts only native.storage.s3 configuration");
        }
        canonical(warehouse);
        CatalogStorageRoutingContract.requireS3Routing(properties);
        required(properties, PREFIX + "access-key");
        required(properties, PREFIX + "secret-key");
    }

    private static boolean isAlternateFileIO(String key) {
        return key.equals("io-impl") || key.startsWith("s3.") || key.startsWith("fs.s3")
                || key.startsWith("client.") || key.startsWith("aws.");
    }

    static IcebergS3Storage create(Map<String, String> properties) {
        validate(properties);
        String warehouse = canonical(required(properties, "warehouse")).toASCIIString().replaceAll("/+$", "");
        var profile = IcebergStorageProfile.from(warehouse, StorageType.S3, properties);
        var settings = S3SdkClients.explicit(profile);
        var sdk = new S3FileIO(settings::sync, settings::async);
        try {
            sdk.initialize(FILE_IO_OPTIONS);
            return new IcebergS3Storage(warehouse, sdk, new IcebergObjectListing(warehouse, profile));
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, sdk);
            throw failure;
        }
    }

    @Override public InputFile newInputFile(String path) { return delegate.newInputFile(object(path)); }
    @Override public InputFile newInputFile(String path, long length) {
        return delegate.newInputFile(object(path), length);
    }
    @Override public OutputFile newOutputFile(String path) { return delegate.newOutputFile(object(path)); }
    @Override public void deleteFile(String path) { delegate.deleteFile(object(path)); }
    @Override public void deleteFiles(Iterable<String> paths) {
        delegate.deleteFiles(() -> StreamSupport.stream(paths.spliterator(), false)
                .map(this::object).iterator());
    }
    @Override public Iterable<FileInfo> listPrefix(String prefix) {
        return listing.list(directory(prefix));
    }
    @Override public void deletePrefix(String prefix) {
        String selected = directory(prefix);
        if (selected.equals(directory(warehouse))) {
            throw new IllegalArgumentException("Iceberg S3 cannot delete its entire catalog warehouse");
        }
        // Official FileIO logical deletion is not exact physical version reclamation.
        deleteFiles(() -> StreamSupport.stream(listPrefix(selected).spliterator(), false)
                .map(FileInfo::location).iterator());
    }
    @Override public Map<String, String> properties() { return FILE_IO_OPTIONS; }
    @Override public void close() {
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, listing::close, delegate::close);
    }

    private String object(String path) {
        return requireObject(warehouse, path);
    }

    private String directory(String path) {
        return requireDirectory(warehouse, path);
    }

    static String requireObject(String warehouse, String path) {
        return CatalogObjectScope.object("s3", warehouse, path);
    }

    static String requireDirectory(String warehouse, String path) {
        return CatalogObjectScope.directory("s3", warehouse, path);
    }

    private static URI canonical(String location) {
        return CatalogObjectScope.canonical("s3", location);
    }

    private static String required(Map<String, String> properties, String key) {
        String value = properties.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required Iceberg storage property: " + key);
        }
        return value;
    }

}
