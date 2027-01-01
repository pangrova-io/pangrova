package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.pangrova.client.jdbc.PangrovaStatement;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.integration.catalog.OrdinaryPublicationNativeQualification.CompactionInput;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The issued build and independent observation run in different, signed Worker processes. */
final class OssScalarIndexQualification {
    private static final String SOURCE = "lake.db.docs";
    private static final String SELECT = "SELECT id FROM " + SOURCE + " WHERE id = ";

    private OssScalarIndexQualification() {}

    /** Observe the independently restarted reader only, keeping the build and observation unchanged. */
    static final class Reader implements AutoCloseable {
        private final AtomicBoolean active = new AtomicBoolean();
        private final AtomicReference<URI> target = new AtomicReference<>();
        private final ProcessWorkerHttpRelay relay;

        Reader() throws IOException {
            relay = new ProcessWorkerHttpRelay(target::get);
        }

        void observe(IndependentLocalProcesses processes) {
            processes.reports().mapWorkerHttpPorts(worker -> {
                if (!active.get() || !"local-worker-1".equals(worker.workerId())) return worker.httpPort();
                target.set(URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                return relay.port();
            });
        }

        @Override public void close() throws InterruptedException {
            relay.close();
        }
    }

    static void verify(Path root, IndependentLocalProcesses processes, CompactionInput input, TestTlsAuthority ca,
            OssVersionedObjectFixture wire, Reader reader) throws Exception {
        var base = input.current();
        var ddl = "CREATE INDEX by_id ON lake.db.docs (id) USING BTREE WITH ('storage'='format','snapshot'='"
                + base.version() + "')";
        wire.clearRequests();
        assertThat(processes.executeSql(ddl, ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
        assertThat(wire.requests()).noneMatch(request -> "PUT".equals(request.method()));
        var source = root.resolve("seed-current-oracle")
                .resolve(PublishedLanceSchemaOracle.sdkManifestPath(base.version()));
        assertThat(Sha256Digests.sha256().digest(Files.readAllBytes(source))).isEqualTo(base.manifestSha256());
        processes.restartWithOssScalarIndexPair(source);
        assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
        wire.clearRequests();
        var built = processes.query(ddl, ResultProtocol.GRPC_TLS);
        assertThat(built.output()).contains("by_id", "PUBLISHED");
        var publication = verifyPublication(processes, input, wire);
        var destination = Files.createDirectory(root.resolve("oss-indexed"));
        wire.clearRequests();
        copyOriginals(publication, input, wire, ca, destination);
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("GET", "HEAD");
            assertThat(request.query()).startsWith("versionId=v");
        });
        verifySdk(root, destination, input);
        verifySql(root, processes, input, wire, reader, publication);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
        org.slf4j.LoggerFactory.getLogger(OssScalarIndexQualification.class).info(
                "event=oss_scalar_index_verified queryId={} sourceVersion={} publishedVersion={} "
                        + "sourceManifestSha256={} publishedManifestSha256={} sdk=15.0.0 oracleSha256={}",
                built.queryId(), base.version(), base.version() + 1,
                java.util.HexFormat.of().formatHex(base.manifestSha256()),
                LocalRuntimeArtifacts.hash(destination.resolve(
                        PublishedLanceSchemaOracle.sdkManifestPath(base.version() + 1))),
                LocalRuntimeArtifacts.hash(root.resolve("oss-scalar-index.log")));
    }

    private static void verifySql(Path root, IndependentLocalProcesses processes, CompactionInput input,
            OssVersionedObjectFixture wire, Reader reader, ProcessMetaAuthority.OriginalLance publication)
            throws Exception {
        // A successfully observed publication cannot authorize a query on either publishing Worker.
        wire.clearRequests();
        assertThat(processes.executeSql(SELECT + 17, ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
        assertThat(wire.requests()).noneMatch(request -> request.path().contains("/_indices/"));
        reader.active.set(true);
        var owner = processes.restartWithOssScalarReader(root.resolve("oss-scalar-index.log"));
        var oracle = JsonMapperFactory.shared().readTree(root.resolve("oss-scalar-results.json").toFile());
        var executions = new HashMap<String, Long>();
        var versions = new HashSet<ExactObjectRevision>(input.currentData().stream()
                .map(ExactReceipt::revision).toList());
        versions.add(publication.manifest().revision());
        publication.members().forEach(member -> versions.add(member.revision()));
        input.currentData().forEach(receipt -> versions.add(receipt.revision()));
        wire.clearRequests();
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            for (long key : List.of(17L, 31L, 601L, 42L)) {
                var expected = oracle.get(Long.toString(key));
                assertThat(expected.isArray()).isTrue();
                var actual = new ArrayList<Long>();
                String queryId;
                if (key == 17) {
                    var result = processes.query(SELECT + key, ResultProtocol.GRPC_TLS);
                    queryId = result.queryId();
                    for (var row : IndependentLocalProcesses.outputRows(result.output())) {
                        assertThat(row).hasSize(1);
                        actual.add(Long.parseLong(row.get(0)));
                    }
                } else {
                    try (var rows = sql.executeQuery(SELECT + key)) {
                        while (rows.next()) {
                            actual.add(rows.getLong(1));
                            assertThat(rows.wasNull()).isFalse();
                        }
                    }
                    queryId = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
                }
                assertThat(actual).hasSize(expected.size());
                for (int i = 0; i < actual.size(); i++) {
                    assertThat(actual.get(i)).isEqualTo(expected.get(i).longValue());
                }
                assertThat(executions.put(queryId, key)).isNull();
            }
        }
        verifySubmissions(reader.relay, owner, input, executions, versions);
        var gets = wire.requests().stream().filter(request -> "GET".equals(request.method())
                && "NATIVE_OSS_PRESIGNED".equals(request.authorization())).toList();
        assertThat(gets).anyMatch(request -> request.path().contains("/_indices/"))
                .anyMatch(request -> request.path().contains("/data/"));
        for (var request : gets) {
            assertThat(versions).anyMatch(version -> request.path().equals("/bucket/" + version.objectKey())
                    && ("versionId=" + version.versionId()).equals(request.query()));
        }
        for (String id : executions.keySet()) requireReleased(processes, id);
        org.slf4j.LoggerFactory.getLogger(OssScalarIndexQualification.class).info(
                "event=oss_scalar_index_selected worker={} version={} queries={} originalGets={}",
                owner.getIncarnationId(), input.current().version() + 1, executions, gets.size());
    }

    private static void verifySubmissions(ProcessWorkerHttpRelay relay, WorkerExecutionIdentity owner,
            CompactionInput input, Map<String, Long> executions, Set<ExactObjectRevision> versions) throws Exception {
        var observed = new HashSet<String>();
        for (var transfer : relay.transfers()) {
            if (!transfer.isTaskSubmission()) continue;
            var task = transfer.submittedTask().taskRequest();
            String id = task.getAttempt().getQueryOrJobId();
            if (!executions.containsKey(id)) continue;
            assertThat(transfer.response().get().statusCode()).isEqualTo(200);
            assertThat(task.getAttempt().getWorkerExecutionIdentity()).isEqualTo(owner);
            assertThat(task.getSplitsCount()).isOne();
            var split = task.getSplits(0);
            assertThat(split.getSourceId()).isEqualTo(SOURCE);
            assertThat(split.getFileDetail().hasLanceScalarIndex()).isTrue();
            var index = split.getFileDetail().getLanceScalarIndex();
            var plan = SubstraitPlanCodec.parse(task.getSubstraitPlan().toByteArray());
            org.pangrova.protocol.catalog.NativeScalarIndexReadCodec.requireOriginalPredicate(plan, SOURCE, index);
            assertThat(index.getFieldName()).isEqualTo("id");
            assertThat(index.getEqualsI64()).isEqualTo(executions.get(id));
            assertThat(index.getPhysicalRows()).isEqualTo(input.rows().size());
            var snapshot = index.getAcceptedSnapshot();
            assertThat(snapshot.getDatasetUri()).isEqualTo(input.current().datasetUri());
            assertThat(snapshot.getVersion()).isEqualTo(input.current().version() + 1);
            var selected = org.pangrova.protocol.catalog.NativeScalarIndexReadCodec.requireSelection(index,
                    split.getCatalog(), org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.OSS_SINGLE);
            assertThat(versions).contains(selected.manifest().revision());
            var bytes = index.getSegmentUuid().asReadOnlyByteBuffer();
            assertThat(bytes.remaining()).isEqualTo(2 * Long.BYTES);
            var prefix = snapshot.getDatasetUri() + "/_indices/" + new UUID(bytes.getLong(), bytes.getLong()) + "/";
            assertThat(selected.objects()).anyMatch(receipt -> receipt.uri().startsWith(prefix))
                    .allSatisfy(receipt -> assertThat(versions).contains(receipt.revision()));
            assertThat(observed.add(id)).isTrue();
        }
        assertThat(observed).isEqualTo(executions.keySet());
        assertThat(relay.forwardingFailures()).isEmpty();
    }

    private static void requireReleased(IndependentLocalProcesses processes, String queryId) {
        await("release of original OSS scalar read " + queryId).atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            var status = processes.status(queryId);
            assertThat(status.drained()).isTrue();
        });
    }

    private static ProcessMetaAuthority.OriginalLance verifyPublication(IndependentLocalProcesses processes,
            CompactionInput input, OssVersionedObjectFixture wire) throws Exception {
        var base = input.current();
        var publication = await("original OSS scalar Meta publication").atMost(60, TimeUnit.SECONDS)
                .until(() -> {
                    var cut = processes.lance("lake", "db", "docs");
                    return cut.reference().version() == base.version() + 1 ? cut : null;
                }, Objects::nonNull);
        var reference = publication.reference();
        assertThat(reference.deployment()).isEqualTo(base.deployment());
        assertThat(reference.tableId()).isEqualTo(base.tableId());
        assertThat(reference.tenant()).isEqualTo(base.tenant());
        assertThat(reference.datasetUri()).isEqualTo(base.datasetUri());
        assertThat(reference.generation()).isEqualTo(base.generation());
        assertThat(reference.exactRevisionScopeSha256()).isEqualTo(base.exactRevisionScopeSha256());
        assertThat(publication.members()).containsAll(input.currentData());
        assertThat(publication.members()).anyMatch(member -> member.uri().contains("/_indices/"));
        assertThat(publication.members().size()).isGreaterThan(input.currentData().size());
        var originals = new HashSet<ExactObjectRevision>(input.currentData().stream().map(ExactReceipt::revision).toList());
        // Exact original publication receipt set: accepted data retained byte for byte plus only index artifacts.
        assertThat(publication.members()).allSatisfy(member ->
                assertThat(member.uri()).startsWith(base.datasetUri() + "/"));
        assertThat(publication.members().stream().map(ExactReceipt::revision).toList()).doesNotHaveDuplicates();
        assertThat(publication.members().stream().map(ExactReceipt::uri).toList())
                .doesNotContain(publication.manifest().uri());
        var added = publication.members().stream().filter(member -> !originals.contains(member.revision())).toList();
        assertThat(added).as("published index artifacts beyond the original accepted data").isNotEmpty();
        assertThat(added).allSatisfy(member -> assertThat(member.uri()).contains("/_indices/"));
        for (var receipt : added) {
            assertThat(wire.requests()).filteredOn(request -> "PUT".equals(request.method())
                    && request.path().equals("/bucket/" + receipt.revision().objectKey())).hasSize(1);
        }
        org.slf4j.LoggerFactory.getLogger(OssScalarIndexQualification.class).info(
                "event=oss_scalar_index_publication version={} membership={} manifest={} members={}",
                reference.version(), reference.membershipId(), publication.manifest().uri(),
                publication.members().size());
        return publication;
    }

    private static void copyOriginals(ProcessMetaAuthority.OriginalLance publication, CompactionInput input,
            OssVersionedObjectFixture wire, TestTlsAuthority ca, Path destination) throws Exception {
        var base = input.current();
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS,
                base.datasetUri(), wire.endpoint(), "cn-hangzhou", Map.of("access-key-id", "fixture",
                        "secret-access-key", "fixture"), Map.of("path-style-access", "true", "sse-type", "AES256"));
        assertThat(location.revisionScopeSha256()).isEqualTo(base.exactRevisionScopeSha256());
        var receipts = new ArrayList<ExactReceipt>(publication.members());
        receipts.add(publication.manifest());
        var old = new HashSet<ExactObjectRevision>(input.currentData().stream().map(ExactReceipt::revision).toList());
        try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                TestHttpsEndpoint.trustContext(ca.root()))) {
            var objects = provider.accessor(location.profile());
            long remaining = 96L * 1024 * 1024;
            for (var receipt : receipts) {
                var revision = receipt.revision();
                assertThat(revision.provider()).isEqualTo(StorageType.OSS);
                assertThat(revision.scopeSha256()).isEqualTo(base.exactRevisionScopeSha256());
                assertThat(revision.sizeBytes()).isBetween(1L, remaining);
                remaining -= revision.sizeBytes();
                assertThat(receipt.uri()).startsWith(base.datasetUri() + "/");
                try (var in = objects.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                    byte[] bytes = in.readNBytes(Math.toIntExact(revision.sizeBytes()) + 1);
                    assertThat(bytes).hasSize(Math.toIntExact(revision.sizeBytes()));
                    assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(receipt.sha256());
                    String relative = receipt.uri().equals(publication.manifest().uri())
                            ? PublishedLanceSchemaOracle.sdkManifestPath(base.version() + 1)
                            : receipt.uri().substring(base.datasetUri().length() + 1);
                    AcceptedSourceSnapshot.requireRelativePath(relative);
                    var file = destination.resolve(relative);
                    Files.createDirectories(file.getParent());
                    Files.write(file, bytes, StandardOpenOption.CREATE_NEW);
                }
                if (old.remove(revision)) {
                    // original accepted DATA is retained byte for byte in the reopened SDK version.
                }
            }
            assertThat(old).isEmpty();
        }
    }

    private static void verifySdk(Path root, Path destination, CompactionInput input) throws Exception {
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var report = root.resolve("oss-scalar-index.log");
        var process = new ProcessBuilder(python, "-I", "-c", """
                import lance, sys, json
                assert lance.__version__ == "15.0.0"
                ds = lance.dataset(sys.argv[1], version=int(sys.argv[2]))
                indices = ds.list_indices()
                assert len(indices) == 1, indices
                index = indices[0]
                assert (index["name"], index["type"], index["fields"]) == ("by_id", "BTree", ["id"]), index
                assert set(index["fragment_ids"]) == {f.fragment_id for f in ds.get_fragments()}
                expected = json.loads(sys.argv[3])
                assert sorted(ds.to_table(columns=["id"])["id"].to_pylist()) == sorted(expected)
                answers = {}
                for key in (17, 31, 601, 42):
                    scan = ds.scanner(columns=["id"], filter=f"id = {key}")
                    plan = scan.explain_plan(True)
                    assert "ScalarIndexQuery:" in plan, plan
                    actual = scan.to_table()["id"].to_pylist()
                    assert actual == [v for v in expected if v == key]
                    answers[str(key)] = actual
                with open(sys.argv[4], "x", encoding="utf-8") as output:
                    json.dump(answers, output)
                print("OSS original BTree", ds.version, index)
                """, destination.toString(), Long.toString(input.current().version() + 1), input.rows().toString(),
                root.resolve("oss-scalar-results.json").toString())
                .redirectErrorStream(true).redirectOutput(report.toFile()).start();
        try {
            assertThat(process.waitFor(90, TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).withFailMessage(() -> {
                try {
                    return Files.readString(report);
                } catch (java.io.IOException failure) {
                    return failure.getMessage();
                }
            }).isZero();
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }
}
