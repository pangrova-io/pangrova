package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTSessionCatalog;

import java.net.URI;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Keeps REST catalog metadata supported without implicit/vended S3 routing. */
final class IcebergRestCatalogWithoutImplicitS3 extends RESTCatalog {
    private Configuration configuration;

    @Override
    public void setConf(Object conf) {
        if (!(conf instanceof Configuration hadoop)) {
            throw new IllegalArgumentException("REST Iceberg requires Hadoop configuration");
        }
        configuration = hadoop;
        super.setConf(conf);
    }

    @Override
    protected RESTSessionCatalog newSessionCatalog(Function<Map<String, String>, RESTClient> clientFactory) {
        return new RESTSessionCatalog(clientFactory, (session, properties) -> {
            String warehouse = properties.get("warehouse");
            if (warehouse != null && !warehouse.isBlank()) {
                requireHadoopLocation(warehouse);
            }
            String requested = properties.getOrDefault("io-impl", "org.apache.iceberg.io.ResolvingFileIO");
            if (!Set.of("org.apache.iceberg.io.ResolvingFileIO", "org.apache.iceberg.hadoop.HadoopFileIO")
                    .contains(requested) || properties.keySet().stream().anyMatch(key -> key.startsWith("s3."))) {
                throw new IllegalArgumentException("REST Iceberg storage-vended S3 is not supported");
            }
            return new HadoopOnlyFileIO(new HadoopFileIO(configuration));
        });
    }

    static String requireHadoopLocation(String location) {
        if (location == null || location.isBlank()) {
            throw new IllegalArgumentException("REST Iceberg location is required");
        }
        if (location.startsWith("/")) {
            return location;
        }
        URI uri = URI.create(location);
        if (uri.getScheme() == null || !Set.of("file", "hdfs").contains(uri.getScheme())
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException("REST Iceberg supports only explicit local or Hadoop storage");
        }
        return location;
    }

    private static final class HadoopOnlyFileIO implements DelegateFileIO {
        private static final long serialVersionUID = 1L;
        private final HadoopFileIO delegate;

        private HadoopOnlyFileIO(HadoopFileIO delegate) {
            this.delegate = delegate;
        }

        @Override public InputFile newInputFile(String path) {
            return delegate.newInputFile(requireHadoopLocation(path));
        }
        @Override public InputFile newInputFile(String path, long length) {
            return delegate.newInputFile(requireHadoopLocation(path), length);
        }
        @Override public OutputFile newOutputFile(String path) {
            return delegate.newOutputFile(requireHadoopLocation(path));
        }
        @Override public void deleteFile(String path) {
            delegate.deleteFile(requireHadoopLocation(path));
        }
        @Override public Iterable<FileInfo> listPrefix(String prefix) {
            return delegate.listPrefix(requireHadoopLocation(prefix));
        }
        @Override public void deletePrefix(String prefix) {
            delegate.deletePrefix(requireHadoopLocation(prefix));
        }
        @Override public void deleteFiles(Iterable<String> paths) {
            delegate.deleteFiles(() -> java.util.stream.StreamSupport.stream(paths.spliterator(), false)
                    .map(IcebergRestCatalogWithoutImplicitS3::requireHadoopLocation).iterator());
        }
        @Override public void close() {
            delegate.close();
        }
    }
}
