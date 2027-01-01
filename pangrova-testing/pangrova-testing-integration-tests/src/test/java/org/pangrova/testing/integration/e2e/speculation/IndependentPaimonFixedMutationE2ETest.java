package org.pangrova.testing.integration.e2e.speculation;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonMutationTaskContract;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.testing.integration.catalog.PaimonOriginalPrimaryKeyRows;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.net.URI;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Fixed-PK F01 prefix: real checked SQL, actual native Worker bucket effects and the accepted SDK publication. */
@E2ETest
@Tag("native-runtime-owner")
public class IndependentPaimonFixedMutationE2ETest extends ContainerTestBase {
    private static final String TABLE = "lake.db.docs";
    private static final SourceTableKey KEY = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
    private static final String CREATE = "CREATE TABLE " + TABLE
            + " (id BIGINT, payload BIGINT, PRIMARY KEY (id) NOT ENFORCED) WITH "
            + "('file.format'='parquet','manifest.merge-min-count'='1000','bucket'='2')";
    private static final String DELETE = "DELETE FROM " + TABLE + " WHERE id >= 4 AND id < 12";
    private static final String EMPTY_INSERT = "INSERT INTO " + TABLE
            + " SELECT CAST(99 AS BIGINT), CAST(990 AS BIGINT) WHERE FALSE";

    private static String merge(boolean unmatched) {
        String values=unmatched
                ? "SELECT CAST(90 AS BIGINT) AS id,CAST(90 AS BIGINT) AS moved,CAST(900 AS BIGINT) AS value_to_write"
                    + " UNION ALL SELECT CAST(91 AS BIGINT),CAST(91 AS BIGINT),CAST(910 AS BIGINT)"
                    + " UNION ALL SELECT CAST(92 AS BIGINT),CAST(92 AS BIGINT),CAST(920 AS BIGINT)"
                : "SELECT CAST(0 AS BIGINT) AS id,CAST(30 AS BIGINT) AS moved,CAST(10 AS BIGINT) AS value_to_write"
                    + " UNION ALL SELECT CAST(1 AS BIGINT),CAST(40 AS BIGINT),CAST(400 AS BIGINT)"
                    + " UNION ALL SELECT CAST(2 AS BIGINT),CAST(2 AS BIGINT),CAST(222 AS BIGINT)";
        return "MERGE INTO "+ TABLE +" t USING (" + values + ") AS s ON t.id=s.id "
                + "WHEN MATCHED THEN UPDATE SET id=s.moved,payload=s.value_to_write";
    }

    @Test
    void reopensEveryFixedGenerationAfterMatchedUnmatchedDeleteAndOrderedKeyRelocation(@TempDir Path reports) throws Exception {
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            run(processes,PaimonQualificationCatalog.minio("lake","warehouse",endpoint),reports,false);
        }
    }

    @Test
    void ossRequiresReadAndWriteCohortsForTheSameCurrentFixedKeys(@TempDir Path reports) throws Exception {
        try(var ca=new org.pangrova.testing.testkit.security.TestTlsAuthority(reports);
                var wire=org.pangrova.testing.testkit.file.OssVersionedObjectFixture.nativeOrdinary(
                        org.pangrova.testing.testkit.security.TestHttpsEndpoint.serverContext(ca.root(),ca.issue("fixed-oss","localhost",false)),
                        bytes->{var crc=new com.aliyun.sdk.service.oss2.hash.CRC64();crc.update(bytes,0,bytes.length);return crc.getValue();},
                        com.aliyun.sdk.service.oss2.utils.Md5Utils::md5AsBase64);
                var processes=IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var trust=reports.resolve("fixed-oss.jks");
            org.pangrova.testing.testkit.security.TestHttpsEndpoint.writeTrustStore(trust,ca.root(),"test-fixture".toCharArray());
            processes.configureOrdinaryOssCompactionTls(ca.root(),trust);
            run(processes,PaimonQualificationCatalog.oss("lake","oss://fixture-bucket/fixed-original",wire.endpoint(),false),reports,true);
        }
    }

    private static void run(IndependentLocalProcesses processes,PaimonQualificationCatalog catalog,Path reports,boolean oss) throws Exception {
            var destinations = List.of(new AtomicReference<URI>(), new AtomicReference<URI>());
            try (var first = new ProcessWorkerHttpRelay(destinations.get(0)::get);
                    var second = new ProcessWorkerHttpRelay(destinations.get(1)::get)) {
                var relays = List.of(first, second);
                processes.reports().mapWorkerHttpPorts(worker -> {
                    int ordinal = switch (worker.workerId()) {
                        case "local-worker-1" -> 0;
                        case "local-worker-2" -> 1;
                        default -> throw new IllegalArgumentException("Unobserved fixed writer");
                    };
                    destinations.get(ordinal).set(URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                    return relays.get(ordinal).port();
                });
                processes.allowCatalog("lake","db");
                processes.provisionPaimonFirstRead(catalog,CREATE);
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.verifyProvisionedPaimon();
                var report = PaimonSdkPreflight.unqualifiedCreate(processes,reports,"lake");
                processes.enrollPaimonCompaction("lake",report);
                processes.command(CREATE,ResultProtocol.GRPC_TLS);
                exercise(processes,relays,reports,oss);
            }
    }

    private static void exercise(IndependentLocalProcesses p,List<ProcessWorkerHttpRelay> relays,Path reports,boolean oss) throws Exception {
        var host = p.paimon("lake");
        var initial = host.initial(KEY).orElseThrow();
        var expected = new TreeMap<Long,Long>();
        var originals = new LinkedHashMap<PaimonRetainedPublication,Map<Long,Long>>();
        // Original F01 includes an empty fixed-key INSERT before the first version.
        var firstEmpty = IndependentPaimonEmptyAppendE2ETest.empty(p, initial.revision(), EMPTY_INSERT, true);
        assertThat(host.initialForRead(KEY, initial)).contains(initial);
        assertThat(host.select(KEY, OptionalLong.empty())).isEmpty();
        if (!oss) assertThat(foregroundRows(p, OptionalLong.empty())).isEmpty();

        PaimonRetainedPublication parent = null;
        for (int round = 0; round < 6; round++) {
            boolean delete = round == 2 || round == 3;
            boolean merge = round >= 4, empty = round == 3 || round == 5;
            if(oss && round==2){
                var check=host.select(KEY,OptionalLong.empty()).orElseThrow().publication();
                assertThat(check).isEqualTo(parent);
                try(var connection=p.openJdbc();var command=connection.createStatement()){
                    // The writer grant by itself must not read or remove any existing OSS key.
                    org.assertj.core.api.Assertions.assertThatThrownBy(()->command.executeUpdate(DELETE))
                            .isInstanceOf(java.sql.SQLException.class);
                }
                assertThat(host.select(KEY,OptionalLong.empty()).orElseThrow().publication()).isEqualTo(check);
                var actual=new TreeMap<Long,Long>();
                for(var row:host.rows(check)) assertThat(actual.put(row.getLong("id"),row.getLong("payload"))).isNull();
                assertThat(actual).containsExactlyInAnyOrderEntriesOf(expected);
                var member=host.original(check);
                assertThat(member.members()).isNotEmpty().allMatch(m->m.uri().startsWith("oss://")&&!m.version().isBlank());
                // The dedicated signed report records actual local official-SDK observations, not formal production qualification.
                var report=java.nio.file.Files.writeString(reports.resolve("actual-fixed-oss-input.txt"),
                        "snapshot="+check.snapshot()+"\nroot="+check.root().tableUuid()+"\nrows="+actual+"\nobjects="+member.members().size()+"\n");
                p.enrollFixedPaimonOssInputs(check,report);
            }
            var beforeNoOp = empty ? Optional.of(RetainedCut.capture(host, parent))
                    : Optional.<RetainedCut>empty();
            String sql = merge ? merge(empty) : delete ? DELETE : inserts(round);
            var done = p.command(sql,ResultProtocol.GRPC_TLS);
            var task = originalTask(relays,done.queryId());
            var request = task.taskRequest();
            var approval = task.taskApproval();
            assertThat(approval.startsWith(PaimonMutationTaskContract.MARKER)).isEqualTo(delete);
            assertThat(approval.startsWith(PaimonMutationTaskContract.MERGE_MARKER)).isEqualTo(merge);
            if(delete||merge) assertThat(PaimonMutationTaskContract.signedOss(approval)).isEqualTo(oss);
            var authorized = PaimonWriteTaskContract.selected(request,approval);
            assertThat(authorized.uuid()).isEqualTo(initial.root().tableUuid());
            assertThat(authorized.parentSnapshot()).isEqualTo(parent == null ? 0 : parent.snapshot());
            assertThat(authorized.reference()).isEqualTo(parent == null ? initial.revision() : parent.revision());
            assertThat(authorized.schemaSha256()).isEqualTo(initial.seed().sha256());
            assertThat(authorized.cohortAllocation()).isNull();
            var fragment = elected(p,done.queryId(),request);
            var receipt = PaimonFixedWorkerWriteReceipt.decode(fragment.toByteArray());
            assertThat(receipt.mode()).isEqualTo(merge ? PaimonFixedWriteMode.PRIMARY_KEY_MERGE : delete ? PaimonFixedWriteMode.PRIMARY_KEY_DELETE : PaimonFixedWriteMode.PRIMARY_KEY_INSERT);
            assertThat(receipt.seedSha256()).isEqualTo(authorized.schemaSha256());
            assertThat(receipt.results().stream().mapToLong(b -> b.primaryKeyEffect().inputRows()).sum())
                    .isEqualTo(empty ? 0 : merge ? 5 : delete ? 8 : 32);
            assertThat(receipt.results().stream().mapToLong(b -> b.primaryKeyEffect().logicalRows()).sum())
                    .isEqualTo(empty ? 0 : merge ? 5 : delete ? 8 : 16);
            final int generation = round;
            assertThat(receipt.results()).allMatch(b -> generation == 0
                    ? b.primaryKeyEffect().priorMaxSequence() == -1 : b.primaryKeyEffect().priorMaxSequence() >= 0);
            var selected = host.select(KEY,OptionalLong.empty()).orElseThrow().publication();
            if (empty) {
                assertThat(receipt.emptyMutation()).isTrue();
                assertThat(receipt.emptyDelete()).isEqualTo(delete);
                assertThat(selected).isEqualTo(parent);
                beforeNoOp.orElseThrow().verify(host);
                assertThat(p.originalWriteProgress(done.queryId()).phase()).isEqualTo(
                        org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED);
            } else {
                assertThat(selected.root()).isEqualTo(initial.root());
                assertThat(selected.snapshot()).isEqualTo(merge ? 4L : round + 1L);
                assertThat(host.snapshot(selected).id()).isEqualTo(selected.snapshot());
                var original = host.original(selected);
                assertThat(original.request().original().parentSnapshot()).isEqualTo(authorized.parentSnapshot());
                assertThat(original.request().original().parentRevision()).isEqualTo(authorized.reference());
                for (var bucket : receipt.results()) {
                    for (var output : bucket.outputs()) {
                        assertThat(original.members()).contains(output.object().toMembershipReceipt(selected.root().scope()));
                    }
                }
                if (merge) {
                    assertThat(expected.remove(0L)).isEqualTo(0L);
                    assertThat(expected.remove(1L)).isEqualTo(10L);
                    expected.put(2L,222L);expected.put(30L,10L);expected.put(40L,400L);
                } else if (delete) expected.subMap(4L,true,12L,false).clear();
                else for (long id = round * 8L; id < round * 8L + 16; id++) expected.put(id,10 * id + round);
                assertThat(originals.putIfAbsent(selected, Map.copyOf(expected))).isNull();
                parent = selected;
            }
            verifySdkHistory(host, originals);
            if (!oss) {
                assertThat(foregroundRows(p, OptionalLong.empty()))
                        .as("current public SQL rows after mutation batch %s", round)
                        .containsExactlyInAnyOrderEntriesOf(expected);
            }
        }
        assertThat(originals).hasSize(4);
        // Original F01 also includes an empty fixed-key INSERT after the ordered MERGE.
        var afterMerge = RetainedCut.capture(host, parent);
        var secondEmpty = IndependentPaimonEmptyAppendE2ETest.empty(p, parent.revision(), EMPTY_INSERT, true);
        assertThat(secondEmpty).isNotEqualTo(firstEmpty);
        afterMerge.verify(host);
        verifySdkHistory(host, originals);
        if (!oss) assertThat(foregroundRows(p, OptionalLong.empty())).containsExactlyInAnyOrderEntriesOf(expected);

        // Reopen each distinct S3 generation through the public SQL path after all later writes.
        // The OSS scenario qualifies only its scoped writer inputs; this does not widen that scope.
        if (!oss) {
            for (var original : originals.entrySet()) {
                long version = original.getKey().snapshot();
                assertThat(foregroundRows(p, OptionalLong.of(version)))
                        .as("public SQL rows at Paimon snapshot %s", version)
                        .containsExactlyInAnyOrderEntriesOf(original.getValue());
            }
        }
    }

    private static void verifySdkHistory(ProcessPaimonCatalog host,
            Map<PaimonRetainedPublication, Map<Long, Long>> originals) throws Exception {
        // Independently reopen every prior exact SDK parent; a latest-table read would hide wrong tombstones.
        int acceptedGeneration = 0;
        for (var original : originals.entrySet()) {
            assertThat(host.select(KEY, OptionalLong.of(original.getKey().snapshot())).orElseThrow().publication())
                    .isEqualTo(original.getKey());
            var visible = PaimonOriginalPrimaryKeyRows.verify(
                    acceptedGeneration++, host.rows(original.getKey()));
            assertThat(visible).containsExactlyInAnyOrderEntriesOf(original.getValue());
        }
    }

    /** A zero-effect SQL operation must preserve the complete original accepted native version. */
    private record RetainedCut(PaimonRetainedPublication publication, ProcessPaimonCatalog.Original original,
            org.apache.paimon.Snapshot snapshot) {
        static RetainedCut capture(ProcessPaimonCatalog host, PaimonRetainedPublication publication) {
            return new RetainedCut(publication, host.original(publication), host.snapshot(publication));
        }

        void verify(ProcessPaimonCatalog host) {
            assertThat(host.select(KEY, OptionalLong.empty()).orElseThrow().publication()).isEqualTo(publication);
            assertThat(host.original(publication)).isEqualTo(original);
            assertThat(host.snapshot(publication)).isEqualTo(snapshot);
        }
    }

    private static Map<Long, Long> foregroundRows(IndependentLocalProcesses processes, OptionalLong snapshot)
            throws SQLException {
        String version = snapshot.isPresent() ? " FOR VERSION AS OF " + snapshot.getAsLong() : "";
        var actual = new TreeMap<Long, Long>();
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id, payload FROM " + TABLE + version)) {
            while (rows.next()) {
                long id = rows.getLong(1);
                assertThat(rows.wasNull()).as("SQL NULL cannot stand in for an expected key of zero").isFalse();
                long payload = rows.getLong(2);
                assertThat(rows.wasNull()).as("SQL NULL cannot stand in for an expected payload of zero").isFalse();
                assertThat(actual).doesNotContainKey(id);
                actual.put(id, payload);
            }
        }
        return actual;
    }

    private static String inserts(int round) {
        String batch = IntStream.range(round * 8,round * 8 + 16).mapToObj(id -> "(" + id + "," + (10 * id + round) + ")")
                .collect(Collectors.joining(","));
        return "INSERT INTO " + TABLE + " VALUES " + batch + "," + batch;
    }

    private static SubmitTaskRequest originalTask(List<ProcessWorkerHttpRelay> relays,String query) throws Exception {
        var originals = new LinkedHashMap<ByteString,SubmitTaskRequest>();
        for (var relay : relays) {
            for (var entry : relay.transfers()) {
                if (!entry.isTaskSubmission()) continue;
                var task = entry.submittedTask();
                if (query.equals(task.taskRequest().getAttempt().getQueryOrJobId())
                        && PaimonWriteTaskContract.isPaimonWrite(task.taskRequest())) {
                    assertThat(entry.response().get()).isNotNull();
                    assertThat(entry.response().get().statusCode()).isEqualTo(200);
                    originals.put(ByteString.copyFrom(entry.body()),task);
                }
            }
            assertThat(relay.forwardingFailures()).isEmpty();
        }
        assertThat(originals).as("one signed fixed-key original, notwithstanding transport replay").hasSize(1);
        return originals.values().iterator().next();
    }

    private static ByteString elected(IndependentLocalProcesses p,String query,org.pangrova.protocol.v2.TaskRequest task) {
        var seal = CanonicalTaskAdmissionSeals.create(task);
        var fragments = new java.util.HashSet<ByteString>();
        for (var event : p.reports().deliveries()) {
            var status = event.report();
            if (!query.equals(status.queryId()) || status.writeResult() == null) continue;
            var bytes = status.writeResult().commitMetadata();
            if (!PaimonFixedWorkerWriteReceipt.isEnvelope(bytes)) continue;
            assertThat(status.writeResult().commitFragments()).isEmpty();
            assertThat(status.terminalEvidence()).isNotNull();
            var report = status.terminalEvidence().report();
            assertThat(report.getAttempt()).isEqualTo(seal.getAttempt());
            assertThat(PaimonFixedWorkerWriteReceipt.decode(bytes).seal()).isEqualTo(seal);
            assertThat(report.getOutputManifestChecksum().getDigest()).isEqualTo(
                    org.pangrova.protocol.checksum.ProtocolChecksums.sha256(ByteString.copyFrom(bytes)).getDigest());
            fragments.add(ByteString.copyFrom(bytes));
        }
        assertThat(fragments).as("original native metadata only").hasSize(1);
        return fragments.iterator().next();
    }
}
