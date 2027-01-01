package org.pangrova.testfixtures.iceberg;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.testing.testkit.MinioContainer;
import org.testcontainers.containers.GenericContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

/** Publish an SDK snapshot and transfer only independently re-read version receipts to the signed test roster. */
public final class DatasetIcebergSnapshot implements AutoCloseable {
    private final GenericContainer<?> server;
    private final S3Client client;
    private final ObjectLocation location;
    private final String root;
    private final String bucket;
    private long snapshot;
    private String uuid;
    private final String tableName;
    private ExactData acceptedData;

    public record ExactData(String uri, String version, long length, String sha256) {}
    public ExactData data() { return java.util.Objects.requireNonNull(acceptedData, "No published data file"); }


    public DatasetIcebergSnapshot() { this("source"); }

    public DatasetIcebergSnapshot(String tableName) {
        if (!List.of("source","tags").contains(tableName)) throw new IllegalArgumentException("Unexpected fixture table");
        this.tableName=tableName;
        String user = "dataset-fixture";
        String password = UUID.randomUUID().toString();
        server = MinioContainer.create().withEnv("MINIO_ROOT_USER", user)
                .withEnv("MINIO_ROOT_PASSWORD", password).withCommand("server", "/data");
        server.start();
        try {
            String endpoint = "http://" + server.getHost() + ":" + server.getMappedPort(9000);
            bucket = "dataset-" + UUID.randomUUID();
            root = "s3://" + bucket + "/warehouse/raw/"+tableName;
            location = ObjectLocation.forRoot("dataset", StorageType.S3, root, endpoint, "us-east-1",
                    Map.of("access-key-id", user, "secret-access-key", password), Map.of("path-style-access", "true"));
            client = S3Client.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(user, password)))
                    .forcePathStyle(true).build();
        } catch (RuntimeException | Error failure) {
            server.stop();
            throw failure;
        }
    }

    public String snapshot() { return Long.toString(snapshot); }
    public String uuid() { return uuid; }
    public String location() { return root; }

    public void publish(Path target) throws IOException {
        client.createBucket(b -> b.bucket(bucket));
        client.putBucketVersioning(b -> b.bucket(bucket)
                .versioningConfiguration(v -> v.status(BucketVersioningStatus.ENABLED)));
        try (var catalog = new InMemoryCatalog(); var out = new DataOutputStream(Files.newOutputStream(target))) {
            catalog.initialize("lake", Map.of("warehouse", "s3://" + bucket + "/warehouse"));
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.optional(1, "label", Types.LongType.get()));
            var table = catalog.createTable(TableIdentifier.of("raw", tableName), schema,
                    PartitionSpec.unpartitioned(), root, Map.of("format-version", "2"));
            var ops = ((HasTableOperations) table).operations();
            String before = ops.current().metadataFileLocation();
            String path = root + "/data/part-0.parquet";
            DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(path))
                    .schema(table.schema()).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
            try (writer) {
                for (long label = 0; label < 7; label++) {
                    var row = GenericRecord.create(table.schema());
                    row.setField("label", label);
                    writer.write(row);
                }
            }
            table.newFastAppend().appendFile(writer.toDataFile()).commit();
            var current = ops.current();
            uuid = current.uuid();
            snapshot = current.currentSnapshot().snapshotId();
            var manifests = current.currentSnapshot().allManifests(table.io());
            if (manifests.size() != 1) throw new IOException("Expected one SDK data manifest");
            out.writeUTF(root);
            out.writeUTF(uuid);
            out.writeLong(snapshot);
            out.writeUTF(location.revisionScopeSha256());
            for (String uri : List.of(before, current.metadataFileLocation(), path,
                    manifests.get(0).path(), current.currentSnapshot().manifestListLocation())) {
                if (!uri.startsWith(root + "/")) throw new IOException("Foreign SDK metadata URI");
                try (var input = table.io().newInputFile(uri).newStream()) {
                    var bytes = input.readNBytes(1_048_577);
                    if (bytes.length == 0 || bytes.length > 1_048_576) throw new IOException("Invalid fixture size");
                    String key = URI.create(uri).getRawPath().substring(1);
                    String version = client.putObject(b -> b.bucket(bucket).key(key), RequestBody.fromBytes(bytes))
                            .versionId();
                    if (version == null || version.equals("null")) throw new IOException("Unversioned fixture object");
                    var verified = client.getObjectAsBytes(b -> b.bucket(bucket).key(key).versionId(version));
                    if (!version.equals(verified.response().versionId()) || !Arrays.equals(bytes, verified.asByteArray())) {
                        throw new IOException("Changed SDK fixture object");
                    }
                    if (uri.equals(path)) acceptedData=new ExactData(uri,version,bytes.length,Sha256Digests.sha256Hex(bytes));
                    out.writeUTF(uri);
                    out.writeUTF(version);
                    out.writeLong(bytes.length);
                    out.writeUTF(Sha256Digests.sha256Hex(bytes));
                }
            }
        }
    }

    @Override public void close() {
        try {
            client.close();
        } finally {
            server.stop();
        }
    }
}
