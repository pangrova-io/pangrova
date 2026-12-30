package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.common.enums.StorageType;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.Map;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original F01 uncertain-upload and historical-reader boundaries, exercised by the real ordinary SQL/Worker path. */
public final class PaimonOriginalWorkerOssHistory {
    private static final String CREATE = "CREATE TABLE lake.db.docs (id BIGINT) WITH ('file.format'='parquet')";
    private static final String ROOT = "oss://fixture-bucket/issued-worker";
    private static final SourceTableKey TABLE = new SourceTableKey(ProcessSecurityAuthority.TENANT,
            new SchemaTableName("db","docs"));

    private PaimonOriginalWorkerOssHistory() {}

    public static void verify(Path root) throws Exception {
        try(var ca = new TestTlsAuthority(root);
            var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                    ca.root(), ca.issue("issued-paimon", "localhost", false)), bytes -> {
                        var crc = new CRC64(); crc.update(bytes, 0, bytes.length); return crc.getValue();
                    }, Md5Utils::md5AsBase64);
            var replacementRole = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                    TestHttpsEndpoint.trustContext(ca.root()));
            var p = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var trust=root.resolve("issued-worker.jks");
            TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
            p.configureOrdinaryOssCompactionTls(ca.root(), trust);
            p.allowCatalog("lake","db"); p.enableOrdinaryWriteReceipts();
            p.provisionPaimonFirstRead(PaimonQualificationCatalog.oss("lake", ROOT, wire.endpoint(), false), CREATE);
            p.startCoordinatorAndFirstWorker(); p.verifyProvisionedPaimon();
            p.enrollPaimonCompaction("lake", PaimonSdkPreflight.unqualifiedCreate(p, root, "lake"));
            p.command(CREATE, ResultProtocol.GRPC_TLS);
            var host=p.paimon("lake");
            var initial=host.initial(TABLE).orElseThrow();
            var firstWrite=p.command("INSERT INTO lake.db.docs VALUES (101)", ResultProtocol.GRPC_TLS);
            var first=host.select(TABLE, OptionalLong.empty()).orElseThrow().publication();
            assertThat(first.root()).isEqualTo(initial.root());assertThat(first.snapshot()).isOne();
            var original=worker(p, firstWrite.queryId());assertThat(original.seal().getAttempt().getQueryOrJobId()).isEqualTo(firstWrite.queryId());
            assertThat(host.original(first).members()).anyMatch(r -> r.uri().equals(original.object().uri())
                    && r.version().equals(original.object().revision().versionId()));
            assertThat(read(p, "SELECT id FROM lake.db.docs ORDER BY id")).containsExactly(101L);

            var before = p.reports().deliveries().size(); int requestMark=wire.requests().size();
            wire.omitPutVersion(true);
            try (var c=p.openJdbc();var sql=c.createStatement()) {
                assertThatThrownBy(()->sql.execute("INSERT INTO lake.db.docs VALUES (888)")).isInstanceOf(SQLException.class);
            } finally { wire.omitPutVersion(false); }
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(()->assertThat(
                    p.reports().deliveries().stream().skip(before).map(delivery->delivery.report())
                            .filter(r->"FAILED".equals(r.state()))).isNotEmpty());
            var failedReports=p.reports().deliveries().stream().skip(before).map(delivery->delivery.report())
                    .filter(r->"FAILED".equals(r.state())).toList();
            var failed=failedReports.stream().map(r->r.queryId()).distinct().toList();
            assertThat(failed).hasSize(1);var uncertain=UUID.fromString(failed.get(0)).toString();
            assertThat(uncertain).isNotEqualTo(firstWrite.queryId());
            assertThat(failedReports).allMatch(r->r.writeResult()==null || r.writeResult().commitMetadata()==null);
            var writes=wire.requests().stream().skip(requestMark).filter(r->"PUT".equals(r.method())).toList();
            assertThat(writes).hasSize(1);var path=writes.get(0).path();
            assertThat(path).startsWith("/fixture-bucket/issued-worker/").endsWith(".parquet");
            assertThat(wire.currentObjects()).anyMatch(o->o.path().equals(path) && !o.version().isBlank());
            assertThat(host.select(TABLE,OptionalLong.empty()).orElseThrow().publication()).isEqualTo(first);
            // No repeat of the unknown mutation: restart the actual Coordinator, leaving both Workers intact.
            p.restartStageCoordinatorKeepingWorkers(()->{});
            assertThat(p.history(uncertain).state()).isEqualTo("FAILED");
            assertThat(host.select(TABLE,OptionalLong.empty()).orElseThrow().publication()).isEqualTo(first);
            // Replace the mutable current key through a separate provider client, not through Meta or the Worker.
            // Keep its byte length unchanged: the original bytes are recoverable only by their retained version.
            var source = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, StorageType.OSS,
                    first.root().scope().tableRoot(), wire.endpoint(), "cn-hangzhou",
                    Map.of("access-key-id", "fixture", "secret-access-key", "fixture"), Map.of("path-style-access", "true"));
            var prior = original.object().revision();
            var relative = source.requireRevisionPath(StorageType.OSS, prior);
            var dataPath = "/" + source.profile().bucket() + "/" + prior.objectKey();
            assertThat(prior.sizeBytes()).isBetween(1L, 1_048_576L);
            var corrupt = new byte[Math.toIntExact(prior.sizeBytes())];
            var overwrite = replacementRole.accessor(source.profile()).put(source, relative,
                    new ByteArrayInputStream(corrupt), corrupt.length, "application/octet-stream");
            assertThat(overwrite.immutableVersionId()).isNotBlank().isNotEqualTo(prior.versionId());
            var persisted = wire.historicalObject(dataPath, prior.versionId()).orElseThrow();
            var changed = wire.historicalObject(dataPath, overwrite.immutableVersionId()).orElseThrow();
            assertThat(changed.bytes()).isEqualTo(persisted.bytes());
            assertThat(changed.sha256()).isNotEqualTo(persisted.sha256());
            var secondWrite=p.command("INSERT INTO lake.db.docs VALUES (202)",ResultProtocol.GRPC_TLS);
            var accepted=host.select(TABLE, OptionalLong.empty()).orElseThrow().publication();
            assertThat(accepted.root()).isEqualTo(first.root());assertThat(accepted.snapshot()).isEqualTo(2);
            var second=worker(p,secondWrite.queryId());assertThat(second.object().uri()).isNotEqualTo(original.object().uri());
            assertThat(host.original(accepted).members()).noneMatch(r->java.net.URI.create(r.uri()).getRawPath()
                    .equals(path.substring("/fixture-bucket".length())));
            assertThat(host.original(accepted).members()).anyMatch(r->r.uri().equals(second.object().uri())
                    && r.version().equals(second.object().revision().versionId()));
            int readerMark = wire.requests().size();
            assertThat(read(p,"SELECT id FROM lake.db.docs FOR VERSION AS OF 1 ORDER BY id")).containsExactly(101L);
            assertThat(read(p,"SELECT id FROM lake.db.docs ORDER BY id")).containsExactly(101L,202L);
            var oldReads = wire.requests().stream().skip(readerMark)
                    .filter(r -> dataPath.equals(r.path()) && "GET".equals(r.method())).toList();
            assertThat(oldReads).isNotEmpty().allSatisfy(r -> assertThat(r.query()).isEqualTo("versionId=" + prior.versionId()));
            assertThat(wire.requests().stream().skip(requestMark).filter(r->path.equals(r.path()) && "PUT".equals(r.method()))).hasSize(1);
            assertThat(wire.requests().stream().skip(requestMark)).noneMatch(r->"DELETE".equals(r.method()));
        }
    }

    private static PaimonWorkerWriteReceipt worker(IndependentLocalProcesses p,String query) {
        var metadata=p.reports().deliveries().stream().map(delivery->delivery.report())
                .filter(r->query.equals(r.queryId())&&r.writeResult()!=null).map(r->r.writeResult().commitMetadata())
                .filter(java.util.Objects::nonNull).filter(PaimonWorkerWriteReceipt::isEnvelope)
                .map(com.google.protobuf.ByteString::copyFrom).distinct().toList();
        assertThat(metadata).hasSize(1);return PaimonWorkerWriteReceipt.decode(metadata.get(0).toByteArray());
    }

    private static List<Long> read(IndependentLocalProcesses p,String statement) throws SQLException {
        var ids=new ArrayList<Long>();
        try(var c=p.openJdbc();var sql=c.createStatement();var rows=sql.executeQuery(statement)){
            while(rows.next()) ids.add(rows.getLong(1));
        }
        return List.copyOf(ids);
    }
}
