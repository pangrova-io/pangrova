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
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.integration.catalog.OrdinaryPublicationNativeQualification.CompactionInput;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.sql.DataSource;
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
    private static final NativeScalarIndexReadProfile PROFILE = NativeScalarIndexReadProfile.OSS_SINGLE;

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
        var db = processes.metadataDataSource();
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
        var receipts = verifyPublication(db, input, wire);
        var destination = Files.createDirectory(root.resolve("oss-indexed"));
        wire.clearRequests();
        copyOriginals(db, input, wire, ca, destination, new HashSet<>(receipts));
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("GET", "HEAD");
            assertThat(request.query()).startsWith("versionId=v");
        });
        verifySdk(root, destination, input);
        verifySql(root, processes, input, wire, reader, receipts);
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
            OssVersionedObjectFixture wire, Reader reader, Set<ExactObjectRevision> publication) throws Exception {
        // A successfully observed publication cannot authorize a query on either publishing Worker.
        wire.clearRequests();
        assertThat(processes.executeSql(SELECT + 17, ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
        assertThat(wire.requests()).noneMatch(request -> request.path().contains("/_indices/"));
        reader.active.set(true);
        var owner = processes.restartWithOssScalarReader(root.resolve("oss-scalar-index.log"));
        var oracle = JsonMapperFactory.shared().readTree(root.resolve("oss-scalar-results.json").toFile());
        var executions = new HashMap<String, Long>();
        var versions = new HashSet<>(publication);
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
        for (String id : executions.keySet()) requireReleased(processes.metadataDataSource(), id, input);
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
            NativeScalarIndexReadCodec.requireOriginalPredicate(plan, SOURCE, index);
            assertThat(split).isEqualTo(NativeScalarIndexReadCodec.split(SOURCE, index, plan, PROFILE));
            assertThat(index.getFieldName()).isEqualTo("id");
            assertThat(index.getEqualsI64()).isEqualTo(executions.get(id));
            assertThat(index.getPhysicalRows()).isEqualTo(input.rows().size());
            var snapshot = index.getAcceptedSnapshot();
            assertThat(snapshot.getDatasetUri()).isEqualTo(input.current().datasetUri());
            assertThat(snapshot.getVersion()).isEqualTo(input.current().version() + 1);
            var selected = NativeScalarIndexReadCodec.requireSelection(index, split.getCatalog(), PROFILE);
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

    private static void requireReleased(DataSource db, String queryId, CompactionInput input) {
        await("release of original OSS scalar read " + queryId).atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                    SELECT h.released_at FROM managed_source_retained_snapshot_pins h
                    JOIN managed_source_publications p USING(fingerprint)
                    WHERE h.owner_namespace=? AND h.owner_generation=0 AND h.owner_attempt=p.fingerprint
                        AND p.published_version=? AND p.catalog_name='lake' AND p.state='ACCEPTED'
                        AND p.dataset_uri=? AND oss_lance_observed_btree(p)
                    """)) {
                query.setString(1, "index-read:" + queryId);
                query.setLong(2, input.current().version() + 1);
                query.setString(3, input.current().datasetUri());
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getTimestamp(1)).isNotNull();
                    assertThat(rows.next()).isFalse();
                }
            }
        });
    }

    private static Set<ExactObjectRevision> verifyPublication(DataSource db, CompactionInput input,
            OssVersionedObjectFixture wire) throws Exception {
        var base = input.current();
        var receipts = new HashSet<ExactObjectRevision>();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT p.fingerprint, p.manifest_relative_path, m.transaction_relative_path, m.execution_id,
                       b.invocation_id AS builder_invocation, o.invocation_id AS observer_invocation,
                       b.worker_endpoint AS builder, o.worker_endpoint AS observer,
                       w.uri, w.object_key, w.object_version, w.bytes, encode(w.sha256,'hex') AS digest
                FROM managed_source_publications p
                JOIN managed_source_mutation_preparations m USING(fingerprint)
                JOIN managed_source_mutation_intents i ON i.execution_id=m.execution_id
                JOIN managed_source_prepare_invocations b ON b.invocation_id=m.invocation_id
                    AND b.fingerprint=p.fingerprint AND b.state='DRAINED' AND b.response_sha256=m.response_sha256
                JOIN managed_source_prepare_invocations o ON o.invocation_id=m.index_observation_invocation_id
                    AND o.fingerprint=p.fingerprint AND o.state='DRAINED'
                    AND o.response_sha256=sha256(m.index_observation_response)
                JOIN write_commit_reserved_objects w ON w.fingerprint=p.fingerprint
                    AND w.state='VERIFIED' AND w.provider='OSS' AND w.storage_scope=p.exact_revision_scope_sha256
                WHERE p.tenant_id=? AND p.table_id=? AND p.dataset_uri=? AND p.exact_revision_scope_sha256=?
                    AND p.inherited_membership=? AND p.published_version=? AND p.state='ACCEPTED'
                    AND i.operation='CREATE_SCALAR_INDEX' AND i.source_name='id'
                    AND m.transaction_provider='OSS' AND m.sdk_index_members IS NULL
                    AND oss_lance_observed_btree(p)
                """)) {
            query.setString(1, base.tenant());
            query.setString(2, base.tableId());
            query.setString(3, base.datasetUri());
            query.setString(4, base.exactRevisionScopeSha256());
            query.setString(5, base.membershipId());
            query.setLong(6, base.version() + 1);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                String membership = rows.getString("fingerprint");
                var paths = new HashSet<String>();
                String manifest = base.datasetUri() + "/" + rows.getString("manifest_relative_path");
                String transaction = base.datasetUri() + "/" + rows.getString("transaction_relative_path");
                org.slf4j.LoggerFactory.getLogger(OssScalarIndexQualification.class).info(
                        "event=oss_scalar_index_publication executionId={} publication={} "
                                + "builderInvocation={} observerInvocation={} manifest={} transaction={}",
                        rows.getString("execution_id"), membership, rows.getString("builder_invocation"),
                        rows.getString("observer_invocation"), manifest, transaction);
                do {
                    assertThat(rows.getString("fingerprint")).isEqualTo(membership);
                    assertThat(rows.getString("builder")).isNotBlank().isNotEqualTo(rows.getString("observer"));
                    var revision = new ExactObjectRevision(StorageType.OSS, base.exactRevisionScopeSha256(),
                            rows.getString("object_key"), rows.getString("object_version"), rows.getLong("bytes"));
                    assertThat(receipts.add(revision)).isTrue();
                    assertThat(rows.getString("uri")).isEqualTo("oss://bucket/" + revision.objectKey());
                    var stored = wire.historicalObject("/bucket/" + revision.objectKey(), revision.versionId());
                    assertThat(stored).contains(new OssVersionedObjectFixture.StoredObject(
                            Math.toIntExact(revision.sizeBytes()), rows.getString("digest")));
                    assertThat(paths.add(rows.getString("uri"))).isTrue();
                    assertThat(wire.requests()).filteredOn(request -> "PUT".equals(request.method())
                            && request.path().equals("/bucket/" + revision.objectKey())).hasSize(1);
                    assertThat(rows.getString("observer")).isNotBlank();
                } while (rows.next());
                assertThat(paths).contains(manifest, transaction)
                        .anyMatch(path -> path.startsWith(base.datasetUri() + "/_indices/"));
            }
        }
        return receipts;
    }

    private static void copyOriginals(DataSource db, CompactionInput input, OssVersionedObjectFixture wire,
            TestTlsAuthority ca, Path destination, Set<ExactObjectRevision> receipts) throws Exception {
        var base = input.current();
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS,
                base.datasetUri(), wire.endpoint(), "cn-hangzhou", Map.of("access-key-id", "fixture",
                        "secret-access-key", "fixture"), Map.of("path-style-access", "true", "sse-type", "AES256"));
        try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                TestHttpsEndpoint.trustContext(ca.root()));
                var connection = db.getConnection(); var query = connection.prepareStatement("""
                WITH published AS (
                    SELECT p.fingerprint,p.manifest_relative_path,p.manifest_sha256,s.data_count
                    FROM managed_source_publications p JOIN managed_source_exact_closure_seals s USING(fingerprint)
                    WHERE p.tenant_id=? AND p.table_id=? AND p.inherited_membership=?
                        AND p.published_version=? AND p.state='ACCEPTED' AND p.naming_scheme='V2'
                ), members AS (
                    SELECT fingerprint,fingerprint AS receipt_fingerprint,manifest_relative_path AS relative_path
                    FROM published UNION ALL
                    SELECT m.fingerprint,m.receipt_fingerprint,m.relative_path
                    FROM managed_source_exact_closure_members m JOIN published USING(fingerprint)
                )
                SELECT p.*,r.relative_path,r.object_key,r.version_id,r.size_bytes,r.content_sha256
                FROM published p JOIN members m USING(fingerprint)
                JOIN managed_source_exact_closure_receipts r ON r.fingerprint=m.receipt_fingerprint
                    AND r.relative_path=m.relative_path AND r.provider='OSS' AND r.scope_sha256=?
                """)) {
            query.setString(1, base.tenant());
            query.setString(2, base.tableId());
            query.setString(3, base.membershipId());
            query.setLong(4, base.version() + 1);
            query.setString(5, base.exactRevisionScopeSha256());
            var original = new HashSet<ExactObjectRevision>();
            input.currentData().forEach(member -> original.add(member.revision()));
            var objects = provider.accessor(location.profile());
            long remaining = 96L * 1024 * 1024;
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                int count = rows.getInt("data_count") + 1;
                do {
                    var relative = rows.getString("relative_path");
                    AcceptedSourceSnapshot.requireRelativePath(relative);
                    var revision = new ExactObjectRevision(StorageType.OSS, base.exactRevisionScopeSha256(),
                            rows.getString("object_key"), rows.getString("version_id"), rows.getLong("size_bytes"));
                    assertThat("oss://bucket/" + revision.objectKey()).isEqualTo(base.datasetUri() + "/" + relative);
                    if (relative.startsWith("data/")) {
                        assertThat(original.remove(revision)).isTrue();
                    } else {
                        assertThat(receipts.remove(revision)).isTrue();
                    }
                    assertThat(revision.sizeBytes()).isBetween(1L, remaining);
                    remaining -= revision.sizeBytes();
                    byte[] bytes;
                    try (var in = objects.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                        bytes = in.readNBytes(Math.toIntExact(revision.sizeBytes()) + 1);
                    }
                    assertThat(bytes).hasSize(Math.toIntExact(revision.sizeBytes()));
                    assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(rows.getString("content_sha256"));
                    if (relative.equals(rows.getString("manifest_relative_path"))) {
                        assertThat(Sha256Digests.sha256().digest(bytes)).isEqualTo(rows.getBytes("manifest_sha256"));
                        relative = PublishedLanceSchemaOracle.sdkManifestPath(base.version() + 1);
                    }
                    var file = destination.resolve(relative);
                    Files.createDirectories(file.getParent());
                    Files.write(file, bytes, StandardOpenOption.CREATE_NEW);
                    count--;
                } while (rows.next());
                assertThat(count).isZero();
                assertThat(original).isEmpty();
                // Only the separately verified transaction is outside the SDK scan closure.
                assertThat(receipts).hasSize(1);
            }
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
