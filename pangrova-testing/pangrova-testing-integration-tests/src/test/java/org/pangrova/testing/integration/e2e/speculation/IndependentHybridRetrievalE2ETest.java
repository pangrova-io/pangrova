package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Isolated
@E2ETest
class IndependentHybridRetrievalE2ETest extends ContainerTestBase {
    private static final String SOURCE = "spec_catalog.default.documents";

    @Test
    void matchAndDistanceRankTheSameSnapshot() throws Exception {
        try (var storage = IndependentStageStorage.nativeIndex();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT);
                var witness=new ProcessNativeTextWitness(processes)) {
            try {
                processes.allowCatalog("index_store", "default");
                processes.configureNativeIndex(storage);
                processes.startCoordinatorAndFirstWorker();
                NativeIndexFixture.createSourceCatalog(processes, storage);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE TABLE " + SOURCE + " (id BIGINT, content VARCHAR, embedding VECTOR(2))");
                    sql.execute("INSERT INTO " + SOURCE + " VALUES (1, 'distributed', CAST(ARRAY[1.0,2.0] AS ARRAY(FLOAT))),"
                            + "(2, 'other', CAST(ARRAY[3.0,4.0] AS ARRAY(FLOAT)))");
                }
                processes.enrollNativeIndex(NativeIndexFixture.qualifyRetirement(storage, processes));
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE INDEX docs_text ON " + SOURCE + " (content) USING INVERTED");
                    var first=awaitPublication(processes,"docs_text",-1,1);
                    assertThat(first.manifest()).isNotBlank();
                    long selected=System.nanoTime();
                    try (var rows = sql.executeQuery("SELECT id, L2_DISTANCE(embedding, ARRAY[1.0,2.0]) AS distance FROM "
                            + SOURCE + " WHERE MATCH(content, 'distributed') ORDER BY L2_DISTANCE(embedding, ARRAY[1.0,2.0]) LIMIT 1")) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(1);
                        // The text and vector producers both put this document first. Either source
                        // alone would contribute only one reciprocal rank, and raw distance is zero.
                        assertThat(rows.getDouble(2)).isCloseTo(2.0 / 61, org.assertj.core.data.Offset.offset(1e-10));
                        assertThat(rows.next()).isFalse();
                    }
                    witness.require(selected,true);
                    var outputs = retainReplacements(processes, storage);
                    var db = processes.metadataDataSource();
                    sql.execute("DROP INDEX docs_text ON " + SOURCE);
                    await("original native index publication physically retired").atMost(Duration.ofMinutes(6))
                            .pollInterval(Duration.ofSeconds(2)).until(() -> sealed(db, outputs));
                    for (var output : outputs) output.verify(storage);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Retrieval diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void appendedDocumentsJoinPublishedBaseWithGlobalBm25AndHybridRanks() throws Exception {
        try (var storage = IndependentStageStorage.nativeIndex();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT);
                var witness=new ProcessNativeTextWitness(processes)) {
            try {
                processes.allowCatalog("index_store", "default");
                processes.configureNativeIndex(storage, true);
                processes.startCoordinatorAndFirstWorker();
                NativeIndexFixture.createSourceCatalog(processes, storage);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE TABLE " + SOURCE + " (id BIGINT, content VARCHAR, embedding VECTOR(2))");
                    sql.execute("INSERT INTO " + SOURCE + " VALUES "
                            + "(2, 'distributed distributed storage', CAST(ARRAY[2.0,2.0] AS ARRAY(FLOAT))),"
                            + "(4, 'local storage system', CAST(ARRAY[8.0,2.0] AS ARRAY(FLOAT)))");
                }
                processes.enrollNativeIndex(NativeIndexFixture.qualify(storage, processes));
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE INDEX docs_forward ON " + SOURCE + " (content) USING INVERTED");
                    var base = awaitPublication(processes, "docs_forward", -1, 1);
                    long selected=System.nanoTime();verifyBm25(sql, 2, 2);witness.require(selected,false);
                    sql.execute("INSERT INTO " + SOURCE + " VALUES "
                            + "(3, 'distributed distributed distributed', CAST(ARRAY[1.0,2.0] AS ARRAY(FLOAT))),"
                            + "(1, 'distributed storage system', CAST(ARRAY[3.0,2.0] AS ARRAY(FLOAT)))");
                    var current = awaitPublication(processes, "docs_forward", base.generation(), 2);
                    assertThat(current.index()).isEqualTo(base.index());
                    assertThat(current.snapshot()).isNotEqualTo(base.snapshot());
                    assertThat(current.manifest()).isNotEqualTo(base.manifest());
                    assertThat(current.corpus()).isNotEqualTo(base.corpus());
                    assertThat(current.sources()).containsAll(base.sources());
                    selected=System.nanoTime();verifyBm25(sql, 4, 3, 2, 1);witness.require(selected,false);
                    selected=System.nanoTime();verifyHybrid(sql);witness.require(selected,true);
                    sql.execute("DROP INDEX docs_forward ON " + SOURCE);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Retrieval diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyBm25(java.sql.Statement sql, int documents, int... ids) throws SQLException {
        // Every field has length three and each matching id is its term frequency.
        double idf = Math.log1p((documents - ids.length + 0.5) / (ids.length + 0.5));
        try (var rows = sql.executeQuery("SELECT id, BM25_SCORE(content, 'distributed') AS score FROM " + SOURCE
                + " WHERE MATCH(content, 'distributed') ORDER BY BM25_SCORE(content, 'distributed') DESC LIMIT 4")) {
            for (int id : ids) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(id);
                double expected = idf * id * 2.2 / (id + 1.2);
                assertThat(rows.getDouble(2)).isCloseTo(expected, org.assertj.core.data.Offset.offset(1e-10));
            }
            assertThat(rows.next()).isFalse();
        }
    }

    private static void verifyHybrid(java.sql.Statement sql) throws SQLException {
        try (var rows = sql.executeQuery("SELECT id, L2_DISTANCE(embedding, ARRAY[1.0,2.0]) AS distance FROM "
                + SOURCE + " WHERE MATCH(content, 'distributed') "
                + "ORDER BY L2_DISTANCE(embedding, ARRAY[1.0,2.0]) LIMIT 3")) {
            for (int rank = 1; rank <= 3; rank++) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(4 - rank);
                assertThat(rows.getDouble(2)).isCloseTo(2.0 / (60 + rank), org.assertj.core.data.Offset.offset(1e-10));
            }
            assertThat(rows.next()).isFalse();
        }
    }

    private record Publication(String index, long generation, String snapshot, String manifest,
                               String corpus, List<String> sources) {}

    private static Publication awaitPublication(IndependentLocalProcesses processes,String name,long previous,int segments) {
        return await("complete Native text publication after " + previous).atMost(Duration.ofSeconds(165))
                .pollInterval(Duration.ofSeconds(1)).until(()->{
                    var issuer=processes.stageAuthority();
                    var cut=issuer.meta().nativeIndex(issuer.coordinator(),SOURCE,name);
                    var proof=org.pangrova.server.coordinator.bootstrap.MetaNativeIndexFixture.verify(cut);
                    var desc=proof.descriptor();
                    if(desc.generation()<=previous||proof.manifest().isEmpty())return null;
                    var manifest=proof.manifest().orElseThrow();
                    assertThat(desc.state()).isEqualTo(org.pangrova.indexing.api.enums.IndexState.READY);
                    assertThat(manifest.tenantId()).isEqualTo(ProcessSecurityAuthority.TENANT);
                    assertThat(manifest.sourceId()).isEqualTo(SOURCE);
                    assertThat(manifest.artifactType()).isEqualTo("TEXT_INDEX");
                    assertThat(manifest.artifactId()).isEqualTo(desc.indexId());
                    assertThat(manifest.generation()).isEqualTo(Integer.toString(desc.generation()));
                    assertThat(manifest.sourceSnapshot()).isEqualTo(desc.buildSnapshotId());
                    var postings=new ArrayList<String>();var locators=new ArrayList<String>();var corpus=new ArrayList<String>();
                    long bytes=0;
                    for(var output:proof.outputs()){
                        var revision=output.exactRevision().orElseThrow();
                        assertThat(revision.matchesLocation(output.opaqueUri(),output.sizeBytes())).isTrue();
                        assertThat(revision.provider()).isEqualTo(org.pangrova.common.enums.StorageType.S3);
                        if(output.scope()==org.pangrova.generation.api.enums.GenerationOutputScope.WORK_UNIT){
                            assertThat(output.objectRole()).isEqualTo("BM25_STATS_SHARD");continue;
                        }
                        bytes=Math.addExact(bytes,output.sizeBytes());
                        switch(output.objectRole()){
                            case "BM25_POSTINGS" -> {assertThat(output.scope().name()).isEqualTo("SOURCE_OBJECT");postings.add(output.sourceObjectId());}
                            case "ROW_LOCATORS" -> {assertThat(output.scope().name()).isEqualTo("SOURCE_OBJECT");locators.add(output.sourceObjectId());}
                            case "BM25_CORPUS_STATS" -> {assertThat(output.scope().name()).isEqualTo("GENERATION");corpus.add(output.checksumSha256());}
                            default -> throw new AssertionError("Unexpected published text role: "+output.objectRole());
                        }
                    }
                    assertThat(postings).hasSize(segments).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(locators);
                    assertThat(postings).containsExactlyInAnyOrderElementsOf(proof.splits().keySet());
                    assertThat(corpus).hasSize(1);assertThat(manifest.objectCount()).isEqualTo(2L*segments+1);
                    assertThat(manifest.totalBytes()).isEqualTo(bytes);
                    return new Publication(desc.indexId(),desc.generation(),manifest.sourceSnapshot(),manifest.manifestSha256(),corpus.get(0),List.copyOf(postings));
                },java.util.Objects::nonNull);
    }

    private record Output(String tenant, String job, String manifest, String key, String version, String successor) {
        void verify(IndependentStageStorage storage) {
            var client = storage.objects();
            var bucket = storage.sourceBucket();
            var versions = client.listObjectVersions(r -> r.bucket(bucket).prefix(key));
            assertThat(versions.isTruncated()).isFalse();
            assertThat(versions.versions()).filteredOn(v -> v.key().equals(key)).extracting(v -> v.versionId())
                    .contains(successor).doesNotContain(version);
            assertThat(versions.deleteMarkers()).noneMatch(m -> m.key().equals(key));
            var latest = client.getObjectAsBytes(r -> r.bucket(bucket).key(key));
            assertThat(latest.response().versionId()).isEqualTo(successor);
            assertThat(latest.asUtf8String()).isEqualTo("independent successor");
        }
    }

    /** Obtain all original outputs, including private build shards, from the original signed
     * DDL and complete Native receipt cohort. The replacement PUT is then independently
     * observed on the versioned source bucket and is not a retirement proof. */
    private static List<Output> retainReplacements(IndependentLocalProcesses processes,IndependentStageStorage storage)throws Exception {
        var issuer=processes.stageAuthority();
        var cut=issuer.meta().nativeIndex(issuer.coordinator(),SOURCE,"docs_text");
        var proof=org.pangrova.server.coordinator.bootstrap.MetaNativeIndexFixture.verify(cut);
        var m=proof.manifest().orElseThrow();var original=cut.original().orElseThrow();
        assertThat(m.tenantId()).isEqualTo(ProcessSecurityAuthority.TENANT);
        assertThat(m.jobId()).isEqualTo(original.job());assertThat(m.artifactId()).isEqualTo(proof.descriptor().indexId());
        assertThat(m.artifactType()).isEqualTo("TEXT_INDEX");assertThat(m.sourceId()).isEqualTo(SOURCE);
        assertThat(m.manifestSha256()).isEqualTo(cut.header().publication().orElseThrow().publication().manifest());
        var result=new ArrayList<Output>();long publishedBytes=0;
        var publishedRoles=new ArrayList<String>();var intermediateRoles=new ArrayList<String>();
        var client=storage.objects();String bucket=storage.sourceBucket();
        for(var o:proof.outputs()){
            var rev=o.exactRevision().orElseThrow();assertThat(rev.provider()).isEqualTo(org.pangrova.common.enums.StorageType.S3);
            String key=rev.objectKey(), version=rev.versionId();
            assertThat(key).startsWith(NativeIndexFixture.PREFIX+"/");assertThat(o.opaqueUri()).isEqualTo("s3://"+bucket+"/"+key);
            if(o.scope()==org.pangrova.generation.api.enums.GenerationOutputScope.WORK_UNIT)intermediateRoles.add(o.objectRole());
            else {publishedBytes=Math.addExact(publishedBytes,o.sizeBytes());publishedRoles.add(o.objectRole());}
            var bytes=client.getObjectAsBytes(r->r.bucket(bucket).key(key).versionId(version));
            assertThat(bytes.response().versionId()).isEqualTo(version);
            assertThat(bytes.response().contentLength()).isEqualTo(o.sizeBytes());assertThat(Sha256Digests.sha256Hex(bytes.asByteArray())).isEqualTo(o.checksumSha256());
            var next=client.putObject(r->r.bucket(bucket).key(key),RequestBody.fromString("independent successor"));
            assertThat(next.versionId()).isNotBlank().isNotIn("null",version);
            result.add(new Output(m.tenantId(),m.jobId(),m.manifestSha256(),key,version,next.versionId()));
        }
        assertThat(publishedRoles).containsExactlyInAnyOrder("BM25_CORPUS_STATS","BM25_POSTINGS","ROW_LOCATORS").hasSize(Math.toIntExact(m.objectCount()));
        assertThat(publishedBytes).isEqualTo(m.totalBytes());assertThat(intermediateRoles).containsExactly("BM25_STATS_SHARD");
        assertThat(result).hasSize(publishedRoles.size()+intermediateRoles.size());assertThat(result).extracting(Output::key).doesNotHaveDuplicates();
        return List.copyOf(result);
    }

    private static boolean sealed(DataSource db, List<Output> outputs) throws SQLException {
        var first = outputs.get(0);
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT o.exact_revision_key,o.exact_revision_version,o.native_index_reclaim_observation,
                       o.native_index_reclaim_absence_reason,o.native_index_reclaimed_at
                FROM artifact_build_jobs j JOIN artifact_build_outputs o USING (tenant_id,job_id)
                WHERE j.tenant_id=? AND j.job_id=? AND j.manifest_sha256=? AND j.native_index_reclaimed_at IS NOT NULL
                """)) {
            query.setString(1, first.tenant());
            query.setString(2, first.job());
            query.setString(3, first.manifest());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return false;
                var pending = new ArrayList<>(outputs);
                do {
                    var key = rows.getString(1);
                    var version = rows.getString(2);
                    assertThat(pending.removeIf(o -> key.equals(o.key()) && version.equals(o.version()))).isTrue();
                    assertThat(rows.getString(3)).isEqualTo("AFTER_DELETE_REQUEST");
                    assertThat(rows.getString(4)).isIn("NO_SUCH_KEY", "NO_SUCH_VERSION");
                    assertThat(rows.getTimestamp(5)).isNotNull();
                } while (rows.next());
                assertThat(pending).isEmpty();
            }
        }
        LoggerFactory.getLogger(IndependentHybridRetrievalE2ETest.class)
                .info("Native index retirement job={} manifest={} outputs={}",
                        first.job(), first.manifest(), outputs.size());
        return true;
    }
}
