package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.pangrova.testing.integration.catalog.DatasetProducerConsistencyFixture;
import org.pangrova.common.client.enums.ResultProtocol;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.server.coordinator.bootstrap.CoordinatorProcessQualificationSupport;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Prove production of the private OSS source without granting any public catalog or table handle. */
@E2ETest
@Tag("native-runtime-owner")
@org.junit.jupiter.api.parallel.Isolated("private Paimon SDK uses the actual fixture TLS trust store")
public final class IndependentPrivatePaimonProducerE2ETest {
    static final String CREATE="CREATE TABLE private_lake.db.docs (id BIGINT) WITH ('file.format'='parquet')";
    static final String LATER_INSERT="INSERT INTO private_lake.db.docs VALUES (9)";
    static final String INSERT="INSERT INTO private_lake.db.docs VALUES (7)";
    @Test void twoOriginalAuthenticatedWritersPreserveHistoricalPrivateOssSnapshot(@TempDir Path root) throws Exception {
        verifyPrivateHistory(root);
    }

    public static void verifyPrivateHistory(Path root) throws Exception {
        try(var ca=new TestTlsAuthority(root);var wire=OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                ca.root(),ca.issue("private-paimon","localhost",false)), bytes->{var crc=new CRC64();
                    crc.update(bytes,0,bytes.length);return crc.getValue();},Md5Utils::md5AsBase64);
                var p=IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var trust=root.resolve("private-oss.jks");
            TestHttpsEndpoint.writeTrustStore(trust,ca.root(),"test-fixture".toCharArray());
            p.configureOrdinaryOssCompactionTls(ca.root(),trust);
            var dir=p.enableCoordinatorQualification(PrivatePaimonProcessMain.class,PrivatePaimonProcessMain.DIRECTORY,
                    "original-private-paimon",PaimonPrivateFixtureIdentity.class,PrivatePaimonPublicationEvidence.class,
                    ProcessMutationFaults.class,CoordinatorProcessQualificationSupport.class);
            Files.setPosixFilePermissions(dir,PosixFilePermissions.fromString("rwx------"));
            p.allowCatalog("private_lake","db");
            p.allowCatalog("spec_catalog","default");
            p.enableOrdinaryWriteReceipts();
            var writer=UUID.randomUUID();var nextWriter=UUID.randomUUID();
            String dest="spec_catalog.default.private_paimon",src="private_lake.db.docs";
            var retention=java.time.Instant.now().plusSeconds(420);
            var survivorUntil=retention.plusSeconds(150);
            var first=dataset(src,dest,1,retention);var second=dataset(src,dest,2,survivorUntil);
            String statement=first.statement();var dataset=first.grant().query();String owner=first.grant().owner();
            p.provisionPrivatePaimon(PaimonQualificationCatalog.oss("private_lake","oss://fixture-bucket/private-first",
                    wire.endpoint(),true),CREATE,INSERT,writer,java.util.List.of(first.grant(),second.grant()),nextWriter,LATER_INSERT);
            p.startCoordinatorAndFirstWorker();
            privateCatalogMustRemainInvisible(p);
            java.sql.SQLException refusal;
            try(var conn=p.openJdbc();var sql=conn.createStatement()) {
                refusal=org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,()->sql.execute(CREATE));
            }
            // The release report records an actual original SQL refusal; no positive qualification is invented.
            var report=Files.writeString(root.resolve("private-original-unqualified.txt"),
                    "Private original refuses ordinary CREATE: " + refusal.getSQLState() + ": " + refusal.getMessage());
            p.enrollPaimonCompaction("private_lake",report);
            p.command("CREATE CATALOG spec_catalog WITH ('connector'='iceberg','type'='meta',"
                    + "'warehouse'='oss://fixture-bucket/retained-dataset-catalog',"
                    + "'native.storage.oss.endpoint'='"+wire.endpoint()+"','native.storage.oss.region'='cn-hangzhou',"
                    + "'native.storage.oss.path-style-access'='true','native.storage.oss.tls-enabled'='true',"
                    + "'native.storage.oss.sse-type'='AES256','native.storage.oss.access-key'='fixture',"
                    + "'native.storage.oss.secret-key'='fixture')",ResultProtocol.GRPC_TLS);
            p.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default",ResultProtocol.GRPC_TLS);
            privateCatalogMustRemainInvisible(p);
            String create=submit(p,dir,"create","",CREATE);
            assertThat(UUID.fromString(create)).isNotEqualTo(writer);
            try(var conn=p.openJdbc();var sql=conn.createStatement()) {
                assertThatThrownBy(()->sql.execute(INSERT)).isInstanceOf(java.sql.SQLException.class);
                assertThatThrownBy(()->sql.execute("SELECT id FROM private_lake.db.docs")).isInstanceOf(java.sql.SQLException.class);
            }
            assertThat(submit(p,dir,"insert",writer.toString(),INSERT)).isEqualTo(writer.toString());
            var reports=p.reports().deliveries().stream().map(delivery->delivery.report())
                    .filter(reporting->writer.toString().equals(reporting.queryId()) && reporting.writeResult()!=null)
                    .map(reporting->reporting.writeResult().commitMetadata()).filter(java.util.Objects::nonNull)
                    .filter(PaimonWorkerWriteReceipt::isEnvelope).map(PaimonWorkerWriteReceipt::decode).toList();
            assertThat(reports).isNotEmpty().allSatisfy(receipt->{
                assertThat(receipt.seal().getAttempt().getQueryOrJobId()).isEqualTo(writer.toString());
                assertThat(receipt.sdkFragment()).isNotEmpty();
                assertThat(receipt.object().revision().versionId()).isNotBlank();
            });
            try(var connection=p.openJdbc();var sql=connection.createStatement()) {
                assertThatThrownBy(()->sql.execute(statement)).isInstanceOf(java.sql.SQLException.class);
            }
            assertThat(submit(p,dir,"dataset",dataset.toString(),statement)).isEqualTo(dataset.toString());
            var sourceKey=new org.pangrova.connector.api.metadata.SourceTableKey(ProcessSecurityAuthority.TENANT,
                    new org.pangrova.connector.api.metadata.table.SchemaTableName("db","docs"));
            var firstSource=p.privatePaimonHolder(first.grant()).select(sourceKey,java.util.OptionalLong.of(1)).orElseThrow().publication();
            assertThatThrownBy(()->p.privatePaimonHolder(second.grant()).original(firstSource))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("holder denied by Meta");
            assertThat(submit(p,dir,"later-insert",nextWriter.toString(),LATER_INSERT)).isEqualTo(nextWriter.toString());
            var secondReports=p.reports().deliveries().stream().map(delivery->delivery.report())
                    .filter(r->r.queryId().equals(nextWriter.toString()) && r.writeResult()!=null)
                    .map(r->r.writeResult().commitMetadata()).filter(java.util.Objects::nonNull)
                    .filter(PaimonWorkerWriteReceipt::isEnvelope).map(PaimonWorkerWriteReceipt::decode).toList();
            assertThat(secondReports).isNotEmpty().allSatisfy(r->{
                assertThat(r.seal().getAttempt().getQueryOrJobId()).isEqualTo(nextWriter.toString());
                assertThat(r.object().revision().versionId()).isNotBlank();
                assertThat(r.sdkFragment()).isNotEmpty();
                assertThat(reports).noneMatch(old->old.object().uri().equals(r.object().uri()));
            });
            var oldCommit=Files.readAllLines(dir.resolve(writer+".native-commit"));
            var nextCommit=Files.readAllLines(dir.resolve(nextWriter+".native-commit"));
            assertThat(oldCommit).hasSize(4);assertThat(nextCommit).hasSize(4);
            assertThat(oldCommit.get(0)).isEqualTo(nextCommit.get(0));assertThat(oldCommit.get(1)).isEqualTo("0");
            assertThat(nextCommit.get(1)).isEqualTo("1");assertThat(Long.parseLong(nextCommit.get(3))).isGreaterThan(Long.parseLong(oldCommit.get(3)));
            for(var issued:java.util.List.of(writer,nextWriter)){
                var nativeSnapshot=org.apache.paimon.utils.JsonSerdeUtil.fromJson(Files.readString(dir.resolve(issued+".native-request")),
                        org.apache.paimon.rest.requests.CommitTableRequest.class).getSnapshot();
                long expected=issued.equals(writer)?1:2;
                assertThat(nativeSnapshot.id()).isEqualTo(expected);assertThat(nativeSnapshot.totalRecordCount()).isEqualTo(expected);
                assertThat(nativeSnapshot.commitKind()).isEqualTo(org.apache.paimon.Snapshot.CommitKind.APPEND);
            }
            assertThat(submit(p,dir,"surviving-dataset",second.grant().query().toString(),second.statement()))
                    .isEqualTo(second.grant().query().toString());
            var survivor=p.datasetEvidence(dest,2,src,"").paimon().orElseThrow();
            var pinned=p.datasetEvidence(dest,1,src,"");
            assertThat(pinned.held()).isTrue(); var original=pinned.paimon().orElseThrow();
            assertThat(original.owner()).isEqualTo(owner);
            assertThat(original.snapshot()).isEqualTo(1);
            assertThat(original.fingerprint()).matches("[0-9a-f]{64}");
            assertThat(original.table()).isNotEqualTo(original.reference());
            assertThat(original.table().toString()).isEqualTo(oldCommit.get(0));
            assertThat(original.reference().toString()).isEqualTo(nextCommit.get(2));
            assertThat(survivor.owner()).isEqualTo(second.grant().owner()).isNotEqualTo(original.owner());
            assertThat(survivor.reference()).isEqualTo(original.reference());
            var oracle=p.privatePaimonHolder(second.grant());
            var published=oracle.select(sourceKey,java.util.OptionalLong.of(1)).orElseThrow().publication();
            assertThat(published.revision()).isEqualTo(original.reference());
            assertThat(published).isEqualTo(firstSource);
            // Reconstruct both independent holders from the original server after the issuing Coordinator has died.
            var firstWorker=p.pid("local-worker-1");var secondWorker=p.pid("local-worker-2");var oldPid=p.coordinatorPid();
            p.restartStageCoordinatorKeepingWorkers(()->{});
            assertThat(p.coordinatorPid()).isNotEqualTo(oldPid);
            assertThat(p.pid("local-worker-1")).isEqualTo(firstWorker);assertThat(p.pid("local-worker-2")).isEqualTo(secondWorker);
            assertThat(p.datasetEvidence(dest,1,src,"").paimon()).contains(original);
            assertThat(p.datasetEvidence(dest,2,src,"").paimon()).contains(survivor);
            assertThat(p.privatePaimonHolder(first.grant()).original(published).request().accepted()).isEqualTo(published);
            try(var trusted=org.pangrova.testing.testkit.security.TestJvmTrustStore.install(trust,"test-fixture")) {
                assertThat(oracle.rows(published)).extracting(row->row.getLong("id")).containsExactly(7L);
            }

            try(var connection=p.openJdbc();var sql=connection.createStatement()) {
                assertThatThrownBy(()->sql.execute("ALTER TRAINING DATASET "+dest+" PUBLISH VERSION 1")).isInstanceOf(java.sql.SQLException.class);
            }
            p.command("ALTER TRAINING DATASET "+dest+" RETIRE VERSION 1",ResultProtocol.GRPC_TLS);
            assertThat(java.time.Instant.now()).isBefore(retention);
            assertThat(p.datasetEvidence(dest,1,src,"").retired()).isFalse();
            org.awaitility.Awaitility.await().atMost(Duration.between(java.time.Instant.now(),retention.plusSeconds(120)))
                    .pollInterval(Duration.ofSeconds(1)).untilAsserted(()->{
                        var released=p.datasetEvidence(dest,1,src,"");
                        assertThat(released.retired()).isTrue();
                        assertThat(released.held()).isFalse();
                        assertThat(released.paimon().orElseThrow()).isEqualTo(original);
                    });
            assertThat(java.time.Instant.now()).isAfterOrEqualTo(retention).isBefore(survivorUntil);
            assertThatThrownBy(()->p.privatePaimonHolder(first.grant()).original(published))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("holder denied by Meta");
            var stillHeld=p.datasetEvidence(dest,2,src,"");
            assertThat(stillHeld.held()).isTrue();assertThat(stillHeld.paimon()).contains(survivor);
            // Supersede the actual original data object with deliberately different bytes of the same length.
            // A current-path lookup must either fail or see the wrong value; only the held native revision can yield id=7.
            var historic=oracle.original(published).members().stream().filter(m->java.net.URI.create(m.uri()).getPath().endsWith(".parquet"))
                    .findFirst().orElseThrow();
            String key=java.net.URI.create(historic.uri()).getRawPath().substring(1);
            var storage=org.pangrova.common.enums.StorageType.OSS;
            var location=org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                    org.pangrova.protocol.source.ExactSourceReadContract.PAIMON_REVISION_PROFILE,storage,
                    published.root().scope().tableRoot(),wire.endpoint(),"cn-hangzhou",Map.of("access-key-id","fixture","secret-access-key","fixture"),
                    Map.of("path-style-access","true"));
            var revision=new org.pangrova.common.file.ExactObjectRevision(storage,location.revisionScopeSha256(),key,historic.version(),historic.bytes());
            String path="/"+location.profile().bucket()+"/"+key;
            try(var trusted=org.pangrova.testing.testkit.security.TestJvmTrustStore.install(trust,"test-fixture");
                    var provider=org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(location.profile())) {
                var bytes=new byte[Math.toIntExact(historic.bytes())];
                var current=provider.accessor(location.profile()).put(location,location.requireRevisionPath(storage,revision),
                        new java.io.ByteArrayInputStream(bytes),bytes.length,"application/octet-stream").immutableVersionId();
                assertThat(current).isNotBlank().isNotEqualTo(historic.version());
                assertThat(wire.currentObjects()).anyMatch(obj->obj.path().equals(path)&&obj.version().equals(current));
                int mark=wire.requests().size();
                assertThat(oracle.rows(published)).extracting(row->row.getLong("id")).containsExactly(7L);
                var reads=wire.requests().stream().skip(mark).filter(req->req.path().equals(path)).toList();
                assertThat(reads).isNotEmpty().allSatisfy(req->{
                    assertThat(req.method()).isIn("HEAD","GET");
                    assertThat(req.query()).isEqualTo("versionId="+historic.version());
                });
            }
            assertThat(java.time.Instant.now()).isBefore(survivorUntil);
            p.command("ALTER TRAINING DATASET "+dest+" RETIRE VERSION 2",ResultProtocol.GRPC_TLS);
            org.awaitility.Awaitility.await().atMost(Duration.between(java.time.Instant.now(),survivorUntil.plusSeconds(120)))
                    .pollInterval(Duration.ofSeconds(1)).untilAsserted(()->{
                        var released=p.datasetEvidence(dest,2,src,"");
                        assertThat(released.retired()).isTrue();assertThat(released.held()).isFalse();
                    });
            assertThatThrownBy(()->oracle.original(published)).isInstanceOf(SecurityException.class)
                    .hasMessageContaining("holder denied by Meta");
            assertThat(wire.requests()).anyMatch(r->r.method().equals("PUT")&&r.path().contains("/private-first/"));
            privateCatalogMustRemainInvisible(p);
            try(var conn=p.openJdbc();var sql=conn.createStatement()) {
                assertThatThrownBy(()->sql.execute(INSERT)).isInstanceOf(java.sql.SQLException.class);
                assertThatThrownBy(()->sql.execute("SELECT id FROM private_lake.db.docs")).isInstanceOf(java.sql.SQLException.class);
            }
        }
    }

    private record Dataset(String statement,org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset grant) {}
    private static Dataset dataset(String src,String dest,long version,java.time.Instant until) throws Exception {
        var parts=dest.split("[.]",-1);
        var key=new org.pangrova.metastore.client.TrainingDatasetClient.Key(ProcessSecurityAuthority.TENANT,
                parts[0],parts[1],parts[2],version);
        var definition=org.pangrova.common.json.JsonMapperFactory.shared().writeValueAsString(
                DatasetProducerConsistencyFixture.attest(Map.of("source_snapshots",Map.of(src,"1"),
                        "source_query","SELECT id FROM "+src,"schema",Map.of("id","BIGINT"),"lineage",java.util.List.of(src),
                        "retention_until_epoch_ms",until.toEpochMilli(),"read_strategy","SNAPSHOT")));
        var statement="CREATE TRAINING DATASET "+dest+" VERSION "+version+" AS '"+definition.replace("'","''")+"'";
        String owner=org.pangrova.connector.api.index.SnapshotPinOwner.forTrainingDataset(
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(
                        java.util.List.of(key.tenant(),key.catalog(),key.schema(),key.dataset(),key.version())))).id();
        return new Dataset(statement,new org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset(key,owner,UUID.randomUUID(),
                org.pangrova.server.coordinator.http.request.QueryRequestFingerprint.request(
                        new org.pangrova.common.client.query.SubmitQueryRequest(statement,Map.of())),1));
    }

    private static void privateCatalogMustRemainInvisible(IndependentLocalProcesses p) {
        assertThatThrownBy(()->p.sourceDeclaration("private_lake")).isInstanceOf(IOException.class)
                .hasMessageMatching("Exact catalog lookup failed (403|404)");
    }

    static String submit(IndependentLocalProcesses p,Path dir,String op,String writer,String sql) throws Exception {
        try(var client=p.coordinatorClientBuilder().build()) {
            var session=client.openSqlSession(new SqlSessionOpenRequest(Map.of(),120_000),UUID.randomUUID().toString());
            try {
                var tmp=Files.createTempFile(dir,"original-",".tmp");
                try(var data=new DataOutputStream(Files.newOutputStream(tmp))) {
                    data.writeUTF(session.sessionId().toString());data.writeLong(session.revision());
                    data.writeUTF(ProcessSecurityAuthority.TENANT);data.writeUTF(ProcessSecurityAuthority.USER);
                    data.writeUTF(writer);data.writeUTF(sql);
                }
                Files.move(tmp,dir.resolve(op+".request"),StandardCopyOption.ATOMIC_MOVE);
                var outcome=dir.resolve(op+".result");
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(100)).until(()->Files.isRegularFile(outcome));
                String result=Files.readString(outcome);assertThat(result).startsWith("FINISHED ");
                return result.substring("FINISHED ".length());
            } finally { client.closeSqlSession(session.sessionId()); }
        }
    }
}
