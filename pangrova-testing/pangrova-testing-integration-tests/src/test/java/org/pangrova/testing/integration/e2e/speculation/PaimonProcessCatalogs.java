package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.options.Options;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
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

    record Published(ProcessPaimonCatalog host, PaimonRetainedPublication publication, String key) {
        org.apache.paimon.Snapshot acceptedSdkSnapshot() {
            return host.snapshot(publication);
        }

        List<Long> sdkRows() throws Exception {
            return host.rows(publication).stream().map(row -> row.getLong("id")).sorted().toList();
        }
    }

    /** Enroll the declared Paimon roles once, then publish the two original SQL generations. */
    static List<Published> publishForSql(IndependentLocalProcesses processes, String catalog) throws Exception {
        var reports = Files.createTempDirectory(processes.warehouse(), "paimon-preflight-");
        var report = PaimonSdkPreflight.unqualifiedCreate(processes, reports, catalog);
        processes.enrollPaimonCompaction(catalog, report);
        return publishWithEnrolledRoles(processes, catalog);
    }

    static List<Published> publishWithEnrolledRoles(IndependentLocalProcesses processes, String catalog)
            throws Exception {
        String name = catalog + ".db.docs";
        processes.command("CREATE TABLE " + name + " (id BIGINT) WITH ('file.format'='parquet',"
                + "'manifest.merge-min-count'='1000')", ResultProtocol.GRPC_TLS);
        var host = processes.paimon(catalog);
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        var result = new ArrayList<Published>();
        var keys = new java.util.HashSet<String>();
        assertThat(host.initial(key)).isPresent();
        for (long value : List.of(7L, 9L)) {
            var write = processes.command("INSERT INTO " + name + " VALUES (" + value + ")", ResultProtocol.GRPC_TLS);
            var publication = host.select(key, java.util.OptionalLong.empty()).orElseThrow().publication();
            var original = host.original(publication);
            if (!result.isEmpty()) {
                var prior = result.get(0).publication();
                assertThat(publication.root().tableUuid()).isEqualTo(prior.root().tableUuid());
                assertThat(publication.snapshot()).isGreaterThan(prior.snapshot());
                assertThat(publication.revision()).isNotEqualTo(prior.revision());
                assertThat(original.request().original().parentRevision()).isEqualTo(prior.revision());
                assertThat(original.request().original().parentSnapshot()).isEqualTo(prior.snapshot());
            }
            var files = original.members().stream().filter(member -> URI.create(member.uri()).getRawPath()
                    .endsWith(".parquet")).filter(member -> keys.add(member.uri())).toList();
            assertThat(files).hasSize(1);
            var file = files.get(0);
            requireWorkerReceipt(processes, write.queryId(), publication, file);
            result.add(new Published(host, publication, URI.create(file.uri()).getRawPath().substring(1)));
        }
        for (var published : result) {
            var exact = published.publication();
            assertThat(host.select(key, java.util.OptionalLong.of(exact.snapshot())).orElseThrow().publication())
                    .isEqualTo(exact);
            assertThat(published.acceptedSdkSnapshot().id()).isEqualTo(exact.snapshot());
        }
        assertThat(result.get(0).sdkRows()).containsExactly(7L);
        assertThat(result.get(1).sdkRows()).containsExactly(7L, 9L);
        return List.copyOf(result);
    }

    /** An SDK row proves contents; only the actual assigned Worker's receipt proves who published the file. */
    private static void requireWorkerReceipt(IndependentLocalProcesses processes, String queryId,
            PaimonRetainedPublication publication, CatalogObjectMembership.Receipt expected) {
        var originals = new java.util.HashSet<com.google.protobuf.ByteString>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            if (!queryId.equals(report.queryId()) || report.writeResult() == null) continue;
            // Managed INSERT sends exactly one original SDK receipt per winning task, not generic connector fragments.
            assertThat(report.writeResult().commitFragments()).isEmpty();
            var wire = report.writeResult().commitMetadata();
            if (!PaimonWorkerWriteReceipt.isEnvelope(wire)) continue;
            var receipt = PaimonWorkerWriteReceipt.decode(wire);
            if (!expected.uri().equals(receipt.object().uri())) continue;
            assertThat(report.terminalEvidence()).isNotNull();
            assertThat(receipt.seal().getAttempt()).isEqualTo(report.terminalEvidence().report().getAttempt());
            assertThat(receipt.object().toMembershipReceipt(publication.root().scope())).isEqualTo(expected);
            originals.add(com.google.protobuf.ByteString.copyFrom(wire));
        }
        // The transport may redeliver an identical terminal report, but never a second original.
        assertThat(originals).as("acknowledged Worker receipt for %s", expected.uri()).hasSize(1);
    }

}
