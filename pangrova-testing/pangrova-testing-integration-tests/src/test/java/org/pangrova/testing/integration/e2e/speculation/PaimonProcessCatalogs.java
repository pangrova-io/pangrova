package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.options.Options;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.worker.function.NativeFunctionConfig;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Starts the real installed Paimon roles and reopens official SDK receipts. No index scenario or SQL oracle is a dependency. */
abstract class PaimonProcessCatalogs extends ContainerTestBase {
    @FunctionalInterface
    interface CatalogScenario {
        void run(IndependentLocalProcesses processes, S3Client objects) throws Exception;
    }

    static void withVersionedCatalog(Path reports, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, false, scenario);
    }

    static final String INDEX_ROOT = "s3://fixture-bucket/warehouse/indexes";

    static void withVersionedCatalog(Path reports, boolean scalar, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, scalar, false, scenario);
    }

    static void withSequenceCatalog(Path reports, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports,false,true,IndependentPaimonFixedSequenceE2ETest.CREATE_SEQUENCE,scenario);
    }

    static void withVersionedCatalog(Path reports, boolean scalar, boolean sequence, CatalogScenario scenario)
            throws Exception {
        withVersionedCatalog(reports, scalar, sequence, null, scenario);
    }

    static void withOriginalPartitionCatalog(Path reports,String sql,java.util.function.Consumer<IndependentLocalProcesses> setup,
            CatalogScenario scenario)throws Exception{
        withVersionedCatalog(reports,false,false,sql,null,setup,scenario);
    }

    static void withFirstReadCatalog(Path reports, String originalTableSql, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, false, false, java.util.Objects.requireNonNull(originalTableSql), scenario);
    }

    static void withVersionedCatalog(Path reports, boolean scalar, boolean sequence, String firstReadSql,
            CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, scalar, sequence, firstReadSql, null, scenario);
    }

    @FunctionalInterface
    interface TakeoverScenario {
        void run(IndependentLocalProcesses processes, S3Client objects, Path barrier, List<ProcessWorkerHttpRelay> workers) throws Exception;
    }

    static void withSealedSequenceCatalog(Path reports, TakeoverScenario scenario) throws Exception {
        withSealedSequenceCatalog(reports,false,scenario);
    }

    static void withSealedSequenceCatalog(Path reports,boolean failedRetirement,TakeoverScenario scenario) throws Exception {
        var barrier = new java.util.concurrent.atomic.AtomicReference<Path>();
        var targets = List.of(new java.util.concurrent.atomic.AtomicReference<URI>(), new java.util.concurrent.atomic.AtomicReference<URI>());
        try (var first = new ProcessWorkerHttpRelay(targets.get(0)::get);
             var second = new ProcessWorkerHttpRelay(targets.get(1)::get)) {
            var workers = List.of(first, second);
            withVersionedCatalog(reports,false,true,IndependentPaimonFixedSequenceE2ETest.CREATE_SEQUENCE,barrier::set, processes -> {
                    if(failedRetirement) processes.qualifyUnsubmittedPaimon();
                    processes.reports().mapWorkerHttpPorts(worker -> {
                        int number = switch (worker.workerId()) {
                            case "local-worker-1" -> 0;
                            case "local-worker-2" -> 1;
                            default -> throw new IllegalStateException("Unexpected Paimon qualification Worker");
                        };
                        targets.get(number).set(URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                        return workers.get(number).port();
                    }); }, (processes, objects) -> scenario.run(processes, objects,
                            java.util.Objects.requireNonNull(barrier.get()), workers));
        }
    }

    static void withVersionedCatalog(Path reports, boolean scalar, boolean sequence, String firstReadSql,
            java.util.function.Consumer<Path> barrier, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, scalar, sequence, firstReadSql, barrier, processes -> {}, scenario);
    }

    static void withVersionedCatalog(Path reports, boolean scalar, boolean sequence, String firstReadSql,
            java.util.function.Consumer<Path> barrier, java.util.function.Consumer<IndependentLocalProcesses> install, CatalogScenario scenario) throws Exception {
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                install.accept(processes);
                processes.allowCatalog("lake", "db");
                if (firstReadSql == null) processes.enablePaimonMinio();
                else processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint),
                        firstReadSql);
                processes.enableOrdinaryWriteReceipts();
                if (scalar) processes.configureScalarArtifacts(INDEX_ROOT);
                if (barrier != null) barrier.accept(processes.enableCoordinatorQualification(
                        PaimonSealedTakeoverFixtureMain.class, PaimonSealedTakeoverFixtureMain.DIRECTORY,
                        "paimon-sealed-takeover", ProcessMutationFaults.class, PaimonConfirmedPageReplay.class, PaimonLostSkipReply.class, PaimonUnsubmittedBoundary.class,PaimonOriginalCompactionReplies.class));
                processes.startCoordinatorAndFirstWorker();
                if (firstReadSql == null) IndependentPaimonDatasetSnapshotE2ETest.declarePaimonCatalog(processes, endpoint);
                else processes.verifyProvisionedPaimon();
                var signedInput = PaimonSdkPreflight.unqualifiedCreate(processes, reports, "lake");
                if (sequence) processes.enrollPaimonSequence("lake", signedInput, barrier != null);
                else processes.enrollPaimonCompaction("lake", signedInput);
                scenario.run(processes, objects);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon versioned catalog diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    record LookupFile(String key, String version) {}
    static SdkMirror provenMirror(ProcessPaimonCatalog serving, S3Client objects,
            Path reports, PaimonRetainedPublication publication) throws Exception {
        var snapshot = serving.snapshot(publication);
        assertThat(snapshot.schemaId()).isEqualTo(publication.root().schemaId());
        return mirror(serving, objects, reports, publication, snapshot);
    }

    // Reopen original receipt bytes with a standalone SDK catalog, independent of the connector's row planner.
    record SdkMirror(Options options, List<LookupFile> data, List<LookupFile> indexes, LookupFile receipt) {}

    static SdkMirror mirror(ProcessPaimonCatalog serving, S3Client objects, Path reports,
            PaimonRetainedPublication publication, org.apache.paimon.Snapshot snapshot) throws Exception {
        var warehouse = Files.createTempDirectory(reports, "lookup-");
        var table = warehouse.resolve("default.db/docs");
        var prefix = publication.root().scope().tableRoot() + "/";
        var data = new ArrayList<LookupFile>();
        var indexes = new ArrayList<LookupFile>();
        String manifest = snapshot.indexManifest() == null ? snapshot.deltaManifestList() : snapshot.indexManifest();
        LookupFile receipt = null;
        var observed = serving.original(publication);
        try {
            var receipts = observed.members();
            assertThat(receipts).hasSize(Math.toIntExact(publication.memberCount()));
            for (var item : receipts) {
                assertThat(item.uri()).startsWith(prefix);
                var relative = item.uri().substring(prefix.length());
                var file = table.resolve(relative).normalize();
                assertThat(file.startsWith(table)).isTrue();
                var key = URI.create(item.uri()).getRawPath().substring(1);
                var bytes = objects.getObjectAsBytes(r -> r.bucket("fixture-bucket").key(key)
                        .versionId(item.version())).asByteArray();
                assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes)).isEqualTo(item.sha256());
                Files.createDirectories(file.getParent());
                Files.write(file, bytes);
                if (file.getFileName().toString().startsWith("data-") && relative.endsWith(".parquet")) {
                    data.add(new LookupFile(key, item.version()));
                }
                if (relative.startsWith("index/")) indexes.add(new LookupFile(key, item.version()));
                if (relative.equals("manifest/" + manifest)) receipt = new LookupFile(key, item.version());
            }
        } finally {
            assertThat(serving.original(publication)).isEqualTo(observed);
        }
        Files.createDirectories(table.resolve("snapshot"));
        Files.writeString(table.resolve("snapshot/snapshot-" + snapshot.id()),
                org.apache.paimon.utils.JsonSerdeUtil.toJson(snapshot));
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        assertThat(receipt).isNotNull();
        return new SdkMirror(options, List.copyOf(data), List.copyOf(indexes), receipt);
    }

    static Options exactMirror(ProcessPaimonCatalog catalog, S3Client objects, Path directory,
            PaimonRetainedPublication publication) throws Exception {
        return provenMirror(catalog, objects, directory, publication).options();
    }

}
