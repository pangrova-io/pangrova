package org.pangrova.connector.iceberg;

import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.Serializable;
import java.net.URI;
import java.util.Map;
import java.util.stream.StreamSupport;

/** SDK S3 IO uses only the catalog's explicit Native storage authority and warehouse directory. */
final class IcebergS3Storage implements DelegateFileIO {
    private static final long serialVersionUID = 1L;
    private static final int MAX_LOCATION_LENGTH = 8192;
    private static final String PREFIX = "native.storage.s3.";
    private static final Map<String, String> FILE_IO_OPTIONS = Map.of(
            "s3.crt.enabled", "false", "s3.analytics-accelerator.enabled", "false");
    private final String warehouse;
    private final S3FileIO delegate;

    private IcebergS3Storage(String warehouse, S3FileIO delegate) {
        this.warehouse = warehouse;
        this.delegate = delegate;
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
        var settings = new Settings(required(properties, PREFIX + "endpoint"),
                required(properties, PREFIX + "region"),
                Boolean.parseBoolean(required(properties, PREFIX + "path-style-access")),
                required(properties, PREFIX + "access-key"), required(properties, PREFIX + "secret-key"),
                properties.getOrDefault(PREFIX + "security-token", ""));
        var sdk = new S3FileIO(settings::sync, settings::async);
        try {
            sdk.initialize(FILE_IO_OPTIONS);
            return new IcebergS3Storage(warehouse, sdk);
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
        return delegate.listPrefix(directory(prefix));
    }
    @Override public void deletePrefix(String prefix) {
        deleteFiles(() -> StreamSupport.stream(listPrefix(prefix).spliterator(), false)
                .map(FileInfo::location).iterator());
    }
    @Override public Map<String, String> properties() { return FILE_IO_OPTIONS; }
    @Override public void close() { delegate.close(); }

    private String object(String path) {
        return requireObject(warehouse, path);
    }

    private String directory(String path) {
        return requireDirectory(warehouse, path);
    }

    static String requireObject(String warehouse, String path) {
        URI root = canonical(warehouse);
        URI object = canonical(path);
        String prefix = root.getPath().replaceAll("/+$", "") + "/";
        if (!root.getAuthority().equals(object.getAuthority()) || !object.getPath().startsWith(prefix)
                || object.getPath().length() <= prefix.length() || object.getPath().endsWith("/")) {
            throw new IllegalArgumentException("Iceberg object is outside its scoped warehouse");
        }
        return path;
    }

    static String requireDirectory(String warehouse, String path) {
        URI root = canonical(warehouse);
        URI directory = canonical(path);
        String prefix = root.getPath().replaceAll("/+$", "");
        String selected = directory.getPath().replaceAll("/+$", "");
        if (!root.getAuthority().equals(directory.getAuthority())
                || !(selected.equals(prefix) || selected.startsWith(prefix + "/"))) {
            throw new IllegalArgumentException("Iceberg directory is outside its scoped warehouse");
        }
        return path.replaceAll("/+$", "") + "/";
    }

    private static URI canonical(String location) {
        if (location == null || location.isBlank() || location.length() > MAX_LOCATION_LENGTH || location.contains("%")
                || location.contains("\\") || location.contains("?") || location.contains("#")) {
            throw new IllegalArgumentException("Iceberg S3 location must be a canonical warehouse path");
        }
        URI uri = URI.create(location);
        if (!"s3".equals(uri.getScheme()) || uri.getHost() == null || uri.getPort() != -1
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || uri.getPath() == null || !uri.getPath().startsWith("/") || uri.getPath().contains("//")
                || !uri.normalize().equals(uri)) {
            throw new IllegalArgumentException("Iceberg S3 location must be a canonical warehouse path");
        }
        return uri;
    }

    private static String required(Map<String, String> properties, String key) {
        String value = properties.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required Iceberg storage property: " + key);
        }
        return value;
    }

    private record Settings(String endpoint, String region, boolean pathStyle, String accessKey,
                            String secretKey, String token) implements Serializable {
        private static final long serialVersionUID = 1L;

        StaticCredentialsProvider credentials() {
            return StaticCredentialsProvider.create(token.isBlank() ? AwsBasicCredentials.create(accessKey, secretKey)
                    : AwsSessionCredentials.create(accessKey, secretKey, token));
        }

        S3Client sync() {
            return S3Client.builder().endpointOverride(URI.create(endpoint)).region(Region.of(region))
                    .forcePathStyle(pathStyle).credentialsProvider(credentials()).build();
        }

        S3AsyncClient async() {
            return S3AsyncClient.builder().endpointOverride(URI.create(endpoint)).region(Region.of(region))
                    .forcePathStyle(pathStyle).credentialsProvider(credentials()).build();
        }
        @Override public String toString() { return "ScopedIcebergS3Settings"; }
    }
}
