package org.pangrova.connector.iceberg;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergS3StorageContractTest {
    private static final String ROOT = "s3://bucket/warehouse";
    private static final Map<String, String> CONFIG = Map.of(
            "warehouse", ROOT, "type", "jdbc", "uri", "jdbc:postgresql://fixture",
            "native.storage.s3.endpoint", "https://storage.example.com", "native.storage.s3.region", "us-east-1",
            "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
            "native.storage.s3.access-key", "test-access", "native.storage.s3.secret-key", "test-secret");

    @Test
    void acceptsOnlyExactWarehouseChildrenAndDirectoryBoundaries() {
        try (var io = IcebergScopedFileIO.create(CONFIG)) {
            assertThat(io.newInputFile(ROOT + "/index/a").location()).isEqualTo(ROOT + "/index/a");
            assertThat(io.listPrefix(ROOT + "/index")).isNotNull();
            assertThat(io.listPrefix(ROOT)).isNotNull();
            for (String bad : List.of("s3://other/warehouse/a", "s3://bucket/warehouse-sibling/a",
                    ROOT + "/a/../b", ROOT + "/a%2fb", ROOT + "/a?x=b", ROOT + "/a//b", ROOT)) {
                assertThatThrownBy(() -> io.newInputFile(bad)).isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> io.listPrefix(ROOT + "-sibling"))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void requiresExplicitCredentialsAndCannotSelectAmbientSdkOrOtherCatalog() {
        assertThatCode(() -> IcebergScopedFileIO.validate(CONFIG)).doesNotThrowAnyException();
        var alternate = new HashMap<>(CONFIG);
        alternate.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        assertThatThrownBy(() -> IcebergScopedFileIO.validate(alternate)).hasMessageContaining("only native.storage");
        alternate.remove("io-impl");
        alternate.put("type", "rest");
        assertThatThrownBy(() -> IcebergScopedFileIO.validate(alternate)).hasMessageContaining("JDBC");
        alternate.put("type", "jdbc");
        alternate.remove("native.storage.s3.secret-key");
        assertThatThrownBy(() -> IcebergScopedFileIO.validate(alternate)).hasMessageContaining("secret-key");
    }

    @Test
    void sharedS3ListingUsesActualSignedRequestsAndStopsOnRepeatedContinuation() throws Exception {
        var requests = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var cycle = new java.util.concurrent.atomic.AtomicBoolean();
        var emptyFirst = new java.util.concurrent.atomic.AtomicBoolean();
        var logicalDelete = new java.util.concurrent.atomic.AtomicReference<String>();
        var bulkDelete = new java.util.concurrent.atomic.AtomicReference<String>();
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("localhost", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                String query = exchange.getRequestURI().getQuery();
                if ("DELETE".equals(exchange.getRequestMethod())) {
                    logicalDelete.set(exchange.getRequestURI().toString());
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }
                if ("POST".equals(exchange.getRequestMethod()) && query != null && query.contains("delete")) {
                    bulkDelete.set(new String(exchange.getRequestBody().readAllBytes(),
                            java.nio.charset.StandardCharsets.UTF_8));
                    byte[] response = ("<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                            + "<Deleted><Key>warehouse/index/a</Key></Deleted>"
                            + "<Deleted><Key>warehouse/index/b</Key></Deleted></DeleteResult>")
                            .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/xml");
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    return;
                }
                requests.add(exchange.getRequestHeaders().getFirst("Authorization") + " " + query);
                boolean second = query.contains("continuation-token=");
                boolean done = second && !cycle.get();
                String key = second ? "warehouse/index/b" : "warehouse/index/a";
                String response = "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                        + "<Name>bucket</Name><Prefix>warehouse/index/</Prefix><MaxKeys>1000</MaxKeys>"
                        + "<KeyCount>" + (emptyFirst.get() && !second ? 0 : 1) + "</KeyCount>"
                        + "<IsTruncated>" + !done + "</IsTruncated>"
                        + (done ? "" : "<NextContinuationToken>next</NextContinuationToken>")
                        + (emptyFirst.get() && !second ? "" : "<Contents><Key>" + key
                        + "</Key><LastModified>2024-01-01T00:00:00.000Z</LastModified>"
                        + "<ETag>sample</ETag><Size>8</Size><StorageClass>STANDARD</StorageClass></Contents>")
                        + "</ListBucketResult>";
                byte[] bytes = response.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/xml");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        var config = new HashMap<>(CONFIG);
        config.put("native.storage.s3.endpoint", "http://localhost:" + server.getAddress().getPort());
        config.put("native.storage.s3.tls-enabled", "false");
        try (var io = IcebergScopedFileIO.create(config)) {
            assertThat(io.properties()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "s3.crt.enabled", "false", "s3.analytics-accelerator.enabled", "false"));
            io.initialize(Map.of());
            assertThatThrownBy(() -> io.deletePrefix(ROOT)).hasMessageContaining("entire catalog warehouse");
            assertThat(requests).isEmpty();
            assertThat(java.util.stream.StreamSupport.stream(
                    io.listPrefix(ROOT + "/index").spliterator(), false).map(org.apache.iceberg.io.FileInfo::location))
                    .containsExactly(ROOT + "/index/a", ROOT + "/index/b");
            assertThat(requests).hasSize(2).allSatisfy(request -> {
                assertThat(request).startsWith("AWS4-HMAC-SHA256").contains("test-access", "prefix=warehouse/index/");
            });
            io.deleteFile(ROOT + "/index/a");
            var deleted = java.net.URI.create(logicalDelete.get());
            assertThat(deleted.getPath()).isEqualTo("/bucket/warehouse/index/a");
            assertThat(deleted.getQuery() == null || !deleted.getQuery().contains("versionId")).isTrue();
            assertThat(requests).hasSize(2);
            io.deleteFiles(List.of(ROOT + "/index/a", ROOT + "/index/b"));
            assertThat(bulkDelete.get()).contains("warehouse/index/a", "warehouse/index/b")
                    .doesNotContain("VersionId");
            assertThat(requests).hasSize(2);

            emptyFirst.set(true);
            assertThat(java.util.stream.StreamSupport.stream(
                    io.listPrefix(ROOT + "/index").spliterator(), false).map(org.apache.iceberg.io.FileInfo::location))
                    .containsExactly(ROOT + "/index/b");
            emptyFirst.set(false);

            cycle.set(true);
            var it = io.listPrefix(ROOT + "/index").iterator();
            assertThat(it.next().location()).endsWith("/index/a");
            assertThatThrownBy(it::hasNext).hasMessageContaining("continuation made no progress");
            var beforeClose = io.listPrefix(ROOT + "/index").iterator();
            io.close();
            assertThatThrownBy(beforeClose::hasNext).hasMessageContaining("listing is closed");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void restCannotReadImplicitS3OrVendedObjectStorageScheme() {
        assertThat(IcebergRestCatalogWithoutImplicitS3.requireHadoopLocation("/tmp/metadata"))
                .isEqualTo("/tmp/metadata");
        assertThat(IcebergRestCatalogWithoutImplicitS3.requireHadoopLocation("hdfs://cluster/path"))
                .isEqualTo("hdfs://cluster/path");
        for (String path : List.of(ROOT + "/a", "s3a://bucket/a", "https://bucket.example/a", "oss://bucket/a")) {
            assertThatThrownBy(() -> IcebergRestCatalogWithoutImplicitS3.requireHadoopLocation(path))
                    .hasMessageContaining("only explicit local or Hadoop");
        }
    }
}
