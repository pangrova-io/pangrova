package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor.CompactionSummary;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.MinioContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergCompactionCandidateIntegrationTest extends ContainerTestBase {
    private static final String BUCKET = "compact-test";
    private static final String ROOT = "s3://" + BUCKET + "/warehouse/db/items";
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "region", Types.StringType.get()),
            Types.NestedField.required(2, "id", Types.LongType.get()));
    private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("region").build();
    private static final IcebergReservedFileIO.Limits LIMITS =
            new IcebergReservedFileIO.Limits(1024 * 1024, 4 * 1024 * 1024, 256, 4);
    private static final StaticCredentialsProvider CREDENTIALS =
            StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin", "minioadmin"));
    @TempDir Path spool;

    @Test
    void stagesTwoPartitionRewriteFromOriginalVersionsAndReplaysOnlyVerifiedObjects() throws Exception {
        var pg = IcebergJdbcTestDatabase.instance();
        try (var ledger = new IcebergReceiptLedgerFixture(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
             var minio = MinioContainer.create().withExposedPorts(9000).withEnv("MINIO_ROOT_USER", "minioadmin")
                     .withEnv("MINIO_ROOT_PASSWORD", "minioadmin").withCommand("server", "/data")) {
            minio.start();
            URI endpoint = URI.create("http://" + minio.getHost() + ":" + minio.getMappedPort(9000));
            var deployment = new SourceCatalogDeployment("lake", UUID.randomUUID().toString(), 1);
            var catalog = new SourceCatalogDeclaration(deployment, "iceberg", Map.of(
                    "type", "jdbc", "warehouse", "s3://" + BUCKET + "/warehouse", "native.storage.s3.endpoint", endpoint.toString(),
                    "native.storage.s3.region", "us-east-1", "native.storage.s3.path-style-access", "true",
                    "native.storage.s3.tls-enabled", "false"), java.util.Set.of());
            var location = IcebergReservedWritePlan.location(catalog, ROOT);
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            try (var storage = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(CREDENTIALS).build()) {
                storage.createBucket(r -> r.bucket(BUCKET));
                storage.putBucketVersioning(r -> r.bucket(BUCKET)
                        .versioningConfiguration(v -> v.status(BucketVersioningStatus.ENABLED)));
                String baseUri = ROOT + "/metadata/00001-original.metadata.json";
                TableMetadata base;
                Map<String, CatalogObjectMembership.Receipt> original;
                try (var io = open("original", scope, location, ledger, Map.of())) {
                    var operations = new IcebergWriteCandidate.CandidateOperations(io,
                            TableMetadata.newTableMetadata(SCHEMA, SPEC, ROOT, Map.of("format-version", "2")), baseUri);
                    var table = new BaseTable(operations, "lake.db.items");
                    var append = table.newAppend();
                    for (String region : List.of("east", "west")) {
                        for (long id = 0; id < 5; id++) {
                            var row = GenericRecord.create(SCHEMA);
                            row.setField("region", region);
                            row.setField("id", id);
                            var key = new PartitionKey(SPEC, SCHEMA);
                            key.partition(row);
                            var output = io.newOutputFile(ROOT + "/data/" + region + "-" + id + ".parquet");
                            var writer = Parquet.writeData(output).schema(SCHEMA).withSpec(SPEC).withPartition(key)
                                    .createWriterFunc(GenericParquetWriter::create).build();
                            try (writer) { writer.write(row); }
                            append.appendFile(writer.toDataFile());
                        }
                    }
                    append.commit();
                    base = operations.current();
                    original = io.freeze();
                }
                var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "holder", 3,
                        IcebergReadBinder.currentVersion(base).token());
                var originalPlan = new CatalogWriteObjectReservation.Plan("original", "b".repeat(64), deployment,
                        "tenant", "db", "items", run.tableId(), UUID.fromString(base.uuid()), -1, StorageType.S3,
                        scope);
                var digest = CatalogObjectMembership.retained(scope, original.values().stream()
                        .sorted(Comparator.comparing(CatalogObjectMembership.Receipt::uri, Utf8Order::compareUnsigned))
                        .iterator()).digest(scope);
                var parent = new IcebergCatalogPublication.Retained(originalPlan, baseUri,
                        base.currentSnapshot().snapshotId(), base.currentSnapshot().sequenceNumber(), digest, original);
                var admission = new IcebergCompactionAdmission("owner", run, parent);
                var plan = admission.plan();
                var originalContents = new ArrayList<String>();
                var originalVersions = storage.listObjectVersions(r -> r.bucket(BUCKET)).versions();
                try (var io = IcebergRetainedFileIO.open(ROOT, location,
                        new S3ObjectStoreAccessorProvider(CREDENTIALS),
                        IcebergPublicationProof.revisions(plan, original), 256, 4)) {
                    var verified = IcebergCompactionParent.verifyReadOnly(admission, io,
                            file -> originalContents.add(file.location()));
                    assertThat(verified.metadata().metadataFileLocation()).isEqualTo(baseUri);
                    assertThat(verified.identity()).isEqualTo(IcebergReadSchema.identity(
                            base, SchemaParser.toJson(base.schema())));
                    assertThat(verified.identity().formatTableUuid()).isEqualTo(base.uuid());
                    assertThat(originalContents).hasSize(10);
                }
                assertThat(storage.listObjectVersions(r -> r.bucket(BUCKET)).versions()).isEqualTo(originalVersions);
                for (var file : storage.listObjectsV2(r -> r.bucket(BUCKET)).contents()) {
                    storage.putObject(r -> r.bucket(BUCKET).key(file.key()),
                            RequestBody.fromBytes(new byte[Math.toIntExact(file.size())]));
                }
                IcebergCompactionCandidate.Candidate candidate;
                try (var io = open(plan.executionId(), scope, location, ledger, original)) {
                    candidate = IcebergCompactionCandidate.stage(admission, io).orElseThrow();
                }
                assertThat(candidate.parentUri()).isEqualTo(baseUri);
                assertThat(candidate.evidence().snapshotId()).isNotEqualTo(base.currentSnapshot().snapshotId());
                assertThat(candidate.evidence().sequence()).isEqualTo(base.lastSequenceNumber() + 1);
                var added = ledger.verified(plan.executionId(), scope);
                assertThat(added).containsKey(candidate.metadataUri());
                assertThat(added.keySet().stream().filter(uri -> uri.endsWith(".parquet"))).hasSize(2);
                assertThat(added.keySet().stream().filter(uri -> uri.endsWith(".avro"))).isNotEmpty();
                assertThat(candidate.inventory()).containsAllEntriesOf(original).containsAllEntriesOf(added);
                long originalDataBytes = original.values().stream().filter(r -> r.uri().endsWith(".parquet"))
                        .mapToLong(CatalogObjectMembership.Receipt::bytes).sum();
                long producedDataBytes = added.values().stream().filter(r -> r.uri().endsWith(".parquet"))
                        .mapToLong(CatalogObjectMembership.Receipt::bytes).sum();
                assertThat(candidate.summary()).isEqualTo(
                        new CompactionSummary(10, 2, originalDataBytes, originalDataBytes - producedDataBytes, 0));
                assertThat(candidate.evidence().selected()).extracting(CatalogObjectMembership.Required::uri)
                        .contains(candidate.metadataUri()).doesNotContain(baseUri);
                assertThat(candidate.evidence().membershipDigest()).matches("[0-9a-f]{64}");
                var terminal = candidate.terminalEvidence();
                assertThat(terminal.runId()).isEqualTo(run.runId());
                assertThat(terminal.fingerprint()).isEqualTo(plan.fingerprint());
                assertThat(terminal.parentFingerprint()).isEqualTo(admission.parent().plan().fingerprint());
                assertThat(terminal.snapshotId()).isEqualTo(candidate.evidence().snapshotId());
                assertThat(terminal.sequence()).isEqualTo(candidate.evidence().sequence());
                assertThat(terminal.membershipDigest()).isEqualTo(candidate.evidence().membershipDigest());
                assertThat(terminal.terminalDetails()).containsEntry(
                        "iceberg_compaction_fingerprint", plan.fingerprint());
                var versions = storage.listObjectVersions(r -> r.bucket(BUCKET)).versions();
                try (var io = open(plan.executionId(), scope, location, ledger, candidate.inventory())) {
                    var wrong = new ConnectorMaintenanceRun(run.tableId(), UUID.randomUUID(), "holder", 3,
                            run.versionBefore());
                    assertThatThrownBy(() -> IcebergCompactionCandidate.stage(
                            new IcebergCompactionAdmission("owner", wrong, parent), io))
                            .hasMessageContaining("different maintenance run");
                    assertThat(IcebergCompactionCandidate.stage(admission, io)).contains(candidate);
                    var next = IcebergPublicationMetadata.read(io, candidate.metadataUri());
                    assertThat(terminal.versionAfter()).isEqualTo(IcebergReadBinder.currentVersion(next).token());
                    assertThat(terminal.terminalDetails()).containsEntry("iceberg_version_after",
                            IcebergReadBinder.currentVersion(next).token());
                    var table = new BaseTable(new StaticTableOperations(next, io), "lake.db.items");
                    try (var tasks = table.newScan().planFiles()) {
                        assertThat(tasks).hasSize(2).allSatisfy(task -> {
                            assertThat(task.file().recordCount()).isEqualTo(5);
                            assertThat(task.file().dataSequenceNumber()).isEqualTo(base.lastSequenceNumber());
                            assertThat(task.file().fileSequenceNumber()).isEqualTo(candidate.evidence().sequence());
                        });
                    }
                    var actual = new ArrayList<String>();
                    try (var rows = IcebergGenerics.read(table).build()) {
                        for (var row : rows) actual.add(row.getField("region") + ":" + row.getField("id"));
                    }
                    assertThat(actual).containsExactlyInAnyOrder("east:0", "east:1", "east:2", "east:3", "east:4",
                            "west:0", "west:1", "west:2", "west:3", "west:4");
                }
                assertThat(storage.listObjectVersions(r -> r.bucket(BUCKET)).versions()).isEqualTo(versions);
            }
        }
    }

    private IcebergReservedFileIO open(String execution, CatalogObjectMembership.Scope scope, ObjectLocation location,
            IcebergReceiptLedgerFixture ledger, Map<String, CatalogObjectMembership.Receipt> inventory) {
        return IcebergReservedFileIO.open(execution, scope, location, new S3ObjectStoreAccessorProvider(CREDENTIALS),
                ledger, spool, LIMITS, inventory);
    }
}
