package org.pangrova.connector.iceberg;

import com.aliyun.oss.ClientBuilderConfiguration;
import com.aliyun.oss.OSS;
import com.aliyun.oss.OSSClientBuilder;
import com.aliyun.oss.common.auth.DefaultCredentialProvider;
import com.aliyun.oss.common.comm.Protocol;
import com.aliyun.oss.common.comm.SignVersion;
import com.aliyun.oss.model.ListObjectsV2Request;
import org.apache.iceberg.aliyun.oss.OSSFileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.protocol.catalog.CatalogObjectScope;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;

import java.io.Serializable;
import java.net.URI;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/** Scoped official SDK metadata candidate; Native OSS qualification is separately gated. */
final class IcebergOssStorage implements DelegateFileIO {
    private static final long serialVersionUID = 1L;
    private static final String PROVIDER = "oss";
    private static final String PREFIX = "native.storage.oss.";
    private static final int PAGE_OBJECTS = 1000;

    private final String warehouse;
    private final OSSFileIO delegate;
    private final Settings settings;
    private transient OSS listingClient;
    private transient boolean closed;

    private IcebergOssStorage(String warehouse, Settings settings) {
        this.warehouse = warehouse;
        this.settings = settings;
        // The pinned Iceberg OSSFileIO.initialize() replaces a supplied
        // client factory. Never invoke it: this explicit V4 supplier is the
        // only storage authority for Iceberg metadata.
        this.delegate = new OSSFileIO(settings::openClient);
    }

    static IcebergOssStorage create(Map<String, String> properties) {
        validate(properties);
        String warehouse = CatalogObjectScope.canonical(PROVIDER, require(properties, "warehouse")).toString();
        var settings = new Settings(require(properties, PREFIX + "endpoint"),
                require(properties, PREFIX + "region"),
                Boolean.parseBoolean(require(properties, PREFIX + "path-style-access")),
                Boolean.parseBoolean(require(properties, PREFIX + "tls-enabled")),
                require(properties, PREFIX + "access-key"), require(properties, PREFIX + "secret-key"),
                properties.getOrDefault(PREFIX + "security-token", ""));
        return new IcebergOssStorage(warehouse, settings);
    }

    static void validate(Map<String, String> properties) {
        CatalogObjectScope.canonical(PROVIDER, require(properties, "warehouse"));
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
        URI directory = URI.create(CatalogObjectScope.directory(PROVIDER, warehouse, prefix));
        String bucket = directory.getAuthority();
        String key = directory.getPath().substring(1);
        return () -> new Listing(bucket, key);
    }

    @Override
    public void deletePrefix(String prefix) {
        String directory = CatalogObjectScope.directory(PROVIDER, warehouse, prefix);
        if (directory.equals(CatalogObjectScope.directory(PROVIDER, warehouse, warehouse))) {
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
        return CatalogObjectScope.object(PROVIDER, warehouse, path);
    }

    private synchronized OSS client() {
        if (closed) {
            throw new IllegalStateException("Iceberg OSS storage is closed");
        }
        if (listingClient == null) {
            listingClient = settings.openClient();
        }
        return listingClient;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            delegate.close();
        } finally {
            if (listingClient != null) {
                listingClient.shutdown();
                listingClient = null;
            }
        }
    }

    private final class Listing implements Iterator<FileInfo> {
        private final String bucket;
        private final String prefix;
        private Iterator<FileInfo> current = List.<FileInfo>of().iterator();
        private String continuation;
        private boolean done;

        private Listing(String bucket, String prefix) {
            this.bucket = bucket;
            this.prefix = prefix;
        }

        @Override
        public boolean hasNext() {
            while (!current.hasNext() && !done) {
                load();
            }
            return current.hasNext();
        }

        private void load() {
            var request = new ListObjectsV2Request(bucket, prefix).withMaxKeys(PAGE_OBJECTS)
                    .withContinuationToken(continuation);
            var page = client().listObjectsV2(request);
            if (!bucket.equals(page.getBucketName()) || !prefix.equals(page.getPrefix())
                    || page.getObjectSummaries().size() > PAGE_OBJECTS) {
                throw new IllegalStateException("OSS listing does not match its exact scoped request");
            }
            var entries = new java.util.ArrayList<FileInfo>();
            for (var item : page.getObjectSummaries()) {
                if (!bucket.equals(item.getBucketName()) || !item.getKey().startsWith(prefix)) {
                    throw new IllegalStateException("OSS listing escaped its exact directory");
                }
                String location = PROVIDER + "://" + bucket + "/" + item.getKey();
                CatalogObjectScope.contained(PROVIDER, warehouse, location);
                // OSS directory marker objects are not Iceberg data files.
                if (!location.endsWith("/")) {
                    entries.add(new FileInfo(object(location), item.getSize(), item.getLastModified().getTime()));
                }
            }
            current = entries.iterator();
            done = !page.isTruncated();
            if (!done) {
                String next = page.getNextContinuationToken();
                if (next == null || next.isBlank() || next.equals(continuation)
                        || page.getObjectSummaries().isEmpty()) {
                    throw new IllegalStateException("OSS listing continuation made no progress");
                }
                continuation = next;
            }
        }

        @Override
        public FileInfo next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return current.next();
        }
    }

    private static String require(Map<String, String> config, String key) {
        String value = config.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing scoped Iceberg OSS setting: " + key);
        }
        return value;
    }

    private record Settings(String endpoint, String region, boolean pathStyle, boolean tls,
                            String accessKey, String secretKey, String token) implements Serializable {
        private OSS openClient() {
            var configuration = new ClientBuilderConfiguration();
            configuration.setSignatureVersion(SignVersion.V4);
            configuration.setProtocol(tls ? Protocol.HTTPS : Protocol.HTTP);
            configuration.setRedirectEnable(false);
            configuration.setExtractSettingFromEndpoint(false);
            configuration.setSLDEnabled(pathStyle);
            var credentials = token.isEmpty()
                    ? new DefaultCredentialProvider(accessKey, secretKey)
                    : new DefaultCredentialProvider(accessKey, secretKey, token);
            return OSSClientBuilder.create().endpoint(endpoint).region(region)
                    .credentialsProvider(credentials).clientConfiguration(configuration).build();
        }

        @Override public String toString() { return "Scoped OSS client settings"; }
    }
}
