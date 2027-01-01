package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataTypes;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.OriginalSdkWriteQualification;
import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.server.bootstrap.VerifiedSdkWriteDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Local release evidence for an independent Paimon SDK commit. No business catalog is installed. */
record IndependentPaimonQualification(List<String> coordinatorArguments, List<String> workerArguments) {
    private static final Identifier TABLE = Identifier.create("qualification", "original");
    private static final String PREFIX = "paimon/";
    private static final int MAX_FILES = 256;
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final List<Long> ROWS = List.of(17L, 29L);

    IndependentPaimonQualification {
        coordinatorArguments = List.copyOf(coordinatorArguments);
        workerArguments = List.copyOf(workerArguments);
    }

    private record Snapshot(long id, String uuid, long schemaId) {}
    private record Member(String version, long size, String sha256) {}

    static IndependentPaimonQualification qualify(IndependentStageStorage storage, NativeProofRoles roles,
            LocalRuntimeArtifacts artifacts, Path directory, byte[] inventory) throws Exception {
        var bucket = roles.paimonBucket();
        var reader = roles.paimonReader();
        if (!storage.directEndpoint().toString().equals(roles.dataProperties().get("native.storage.s3.endpoint"))
                || !"https".equals(storage.directEndpoint().getScheme())
                || bucket.equals(roles.dataBucket()) || bucket.equals(storage.sourceBucket())
                || roles.proofRoot().startsWith("s3://" + bucket + "/")
                || bucket.equals(storage.managedBucket()) || reader == roles.paimonObjects()) {
            throw new IllegalStateException("The SDK qualification requires its own bucket and reader");
        }
        requireRoster(reader, bucket, Map.of());
        Path producer = Files.createDirectory(directory.resolve("producer"));
        Snapshot snapshot = commit(producer, directory.resolve("spill"));
        var versions = publish(roles.paimonObjects(), bucket, producer);
        // Prevent an embedded absolute source path from satisfying the independent reopen.
        Files.move(producer, directory.resolve("original-sdk-output"));
        requireRoster(reader, bucket, versions);
        Path selected = Files.createDirectory(directory.resolve("reader"));
        restore(reader, bucket, versions, selected);
        verify(selected, snapshot);
        requireRoster(reader, bucket, versions);

        var tenant = ProcessSecurityAuthority.TENANT;
        var deployment = new SourceCatalogDeployment("paimon_qualification", snapshot.uuid(), snapshot.id());
        var config = Map.of("warehouse", "s3://" + bucket + "/" + PREFIX,
                "native.storage.s3.endpoint", storage.directEndpoint().toString(),
                "native.storage.s3.region", "us-east-1", "native.storage.s3.path-style-access", "true",
                "native.storage.s3.tls-enabled", "true");
        var source = new SourceCatalogDeclaration(deployment, "paimon", config, Set.of(tenant),
                new PaimonConnectorFactory().storageContract());
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(source.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(source)).build();
        String cohort = OriginalSdkWriteQualification.cohort(binding, tenant);
        var report = Files.write(directory.resolve("paimon-sdk-original.json"),
                JsonMapperFactory.shared().writeValueAsBytes(Map.of(
                        "cohort", cohort, "tenant", tenant, "storage", config, "name", deployment.catalog(),
                        "snapshot", snapshot, "table", TABLE.toString(), "members", versions, "rows", ROWS)),
                StandardOpenOption.CREATE_NEW);
        var signed = LocalReleaseEvidence.PAIMON_WRITE.signedArguments(directory, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), cohort,
                Map.of(TrustedReleaseRole.PAIMON_ORIGINAL_SDK_WRITE, report), inventory);
        var coordinator = new ArrayList<>(signed);
        coordinator.addAll(List.of("--paimon-write-drafts", Files.createDirectory(
                directory.resolve("coordinator-drafts")).toString()));
        var artifact = artifacts.roleArtifact("coordinator");
        var verified = VerifiedSdkWriteDeployment.coordinator(OriginalSdkWriter.PAIMON_211,
                coordinator.toArray(String[]::new), artifact).orElseThrow();
        if (!verified.qualification().supports(binding, tenant)) {
            throw new IllegalStateException("Paimon deployment differs from its original SDK cohort");
        }
        var worker = new ArrayList<>(signed);
        worker.addAll(List.of("--paimon-write-coordinator-artifact", artifact.toString()));
        return new IndependentPaimonQualification(coordinator, worker);
    }

    private static CatalogContext context(Path root) {
        var options = new Options();
        options.setString("warehouse", root.toUri().toString());
        return CatalogContext.create(options);
    }

    private static Snapshot commit(Path root, Path spill) throws Exception {
        try (var catalog = CatalogFactory.createCatalog(context(root))) {
            catalog.createDatabase(TABLE.getDatabaseName(), false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("file.format", "parquet").build(), false);
            var builder = ((FileStoreTable) catalog.getTable(TABLE)).newBatchWriteBuilder();
            try (var io = new IOManagerImpl(spill.toString());
                    var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.withIOManager(io);
                for (long row : ROWS) writer.write(GenericRow.of(row));
                commit.commit(writer.prepareCommit());
            }
            var result = ((FileStoreTable) catalog.getTable(TABLE)).latestSnapshot().orElseThrow();
            if (result.id() <= 0 || result.uuid() == null || result.uuid().isBlank()) {
                throw new IllegalStateException("Expected an independently identifiable Paimon snapshot");
            }
            return new Snapshot(result.id(), result.uuid(), result.schemaId());
        }
    }

    private static Map<String, Member> publish(S3Client client, String bucket, Path root) throws Exception {
        var versions = new TreeMap<String, Member>();
        long total = 0;
        try (var files = Files.walk(root)) {
            for (var path : files.filter(Files::isRegularFile).limit(MAX_FILES + 1L).toList()) {
                long size = Files.size(path);
                total = Math.addExact(total, size);
                if (versions.size() == MAX_FILES || total > MAX_BYTES || !path.toRealPath().startsWith(root.toRealPath())) {
                    throw new IllegalStateException("Paimon SDK output exceeds its isolated allocation");
                }
                String key = PREFIX + root.relativize(path).toString().replace('\\', '/');
                var digest = Sha256Digests.sha256Hex(Files.readAllBytes(path));
                var put = client.putObject(r -> r.bucket(bucket).key(key).ifNoneMatch("*"),
                        RequestBody.fromFile(path));
                var version = put.versionId();
                if (version == null || version.isBlank() || version.equals("null")
                        || versions.put(key, new Member(version, size, digest)) != null) {
                    throw new IllegalStateException("Paimon original does not have a unique object version");
                }
            }
        }
        if (versions.isEmpty()) throw new IllegalStateException("Missing Paimon SDK originals");
        return versions;
    }

    private static void requireRoster(S3Client reader, String bucket, Map<String, Member> expected) {
        var roster = reader.listObjectVersions(r -> r.bucket(bucket).prefix(PREFIX).maxKeys(MAX_FILES + 1));
        if (!Boolean.FALSE.equals(roster.isTruncated()) || !roster.deleteMarkers().isEmpty()
                || !roster.commonPrefixes().isEmpty() || roster.versions().size() != expected.size()) {
            throw new IllegalStateException("Unexpected Paimon object version history");
        }
        var remaining = new TreeMap<>(expected);
        for (var version : roster.versions()) {
            var required = remaining.remove(version.key());
            if (required == null || !required.version().equals(version.versionId())
                    || required.size() != version.size() || !Boolean.TRUE.equals(version.isLatest())) {
                throw new IllegalStateException("Independent Paimon object history does not match the issued versions");
            }
        }
    }

    private static void restore(S3Client reader, String bucket, Map<String, Member> versions, Path root)
            throws Exception {
        for (var item : versions.entrySet()) {
            var member = item.getValue();
            var path = root.resolve(item.getKey().substring(PREFIX.length())).normalize();
            if (!path.startsWith(root)) throw new IllegalStateException("Invalid Paimon object location");
            try (var in = reader.getObject(r -> r.bucket(bucket).key(item.getKey()).versionId(member.version()))) {
                byte[] bytes = in.readNBytes(Math.toIntExact(member.size()) + 1);
                if (!member.version().equals(in.response().versionId()) || bytes.length != member.size()
                        || !Sha256Digests.matchesSha256(bytes, member.sha256())) {
                    throw new IllegalStateException("Paimon version read differs from the original SDK output");
                }
                Files.createDirectories(path.getParent());
                Files.write(path, bytes, StandardOpenOption.CREATE_NEW);
            }
        }
    }

    private static void verify(Path root, Snapshot expected) throws Exception {
        try (var catalog = CatalogFactory.createCatalog(context(root))) {
            var table = (FileStoreTable) catalog.getTable(TABLE);
            var snapshot = table.latestSnapshot().orElseThrow();
            if (snapshot.id() != expected.id() || !expected.uuid().equals(snapshot.uuid())
                    || snapshot.schemaId() != expected.schemaId()) {
                throw new IllegalStateException("Paimon original snapshot changed");
            }
            var rows = new ArrayList<Long>();
            var reader = table.newReadBuilder().newRead();
            for (var split : table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL).read().dataSplits()) {
                if (split.snapshotId() != snapshot.id()) throw new IllegalStateException("Foreign SDK split");
                try (var input = reader.createReader(split).toCloseableIterator()) {
                    while (input.hasNext()) rows.add(input.next().getLong(0));
                }
            }
            if (!rows.stream().sorted().toList().equals(ROWS)) throw new IllegalStateException("Paimon rows changed");
        }
    }
}
