package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ObjectLockEnabled;
import software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import static org.assertj.core.api.Assertions.assertThat;

/** Real JDBC → independent Coordinator/Worker/Meta plus genuine versioned source and artifact objects. */
public final class IndependentIndexCommitScope {
    private static final String TABLE="lake.db.commit_source";
    private static final String BUCKET="fixture-bucket";
    private IndependentIndexCommitScope(){}
    public static void verify(boolean rapid, Path scratch)throws Exception{
        try(var minio=IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var fleet=IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)){
            var endpoint=startRetainedMinio(minio);
            try(var objects=client(endpoint)){
                fleet.allowCatalog("lake","db");fleet.enableIcebergScalarRefresh();fleet.enableOrdinaryWriteReceipts();
                fleet.startCoordinatorAndFirstWorker();
                IndependentIcebergWriteE2ETest.declareCatalog(fleet,endpoint,"lake","warehouse");
                fleet.command("CREATE SCHEMA lake.db",ResultProtocol.GRPC_TLS);
                // Never use an earlier SQL refusal or handcrafted manifest as evidence for first-write qualification.
                try(var db=fleet.openJdbc();var sql=db.createStatement()){
                    sql.execute("CREATE TABLE "+TABLE+" (user_id BIGINT, name VARCHAR)");
                    sql.execute("INSERT INTO "+TABLE+" VALUES (1, 'Alice'), (2, 'Bob')");
                    var parent=head(fleet);sql.execute("CREATE INDEX idx_bf ON "+TABLE+" (user_id) USING BLOOM_FILTER");
                    var first=await(fleet,parent,objects,scratch,List.of(1L,2L));
                    if(rapid)for(int i=10;i<15;i++)sql.execute("INSERT INTO "+TABLE+" VALUES ("+i+", 'User"+i+"')");
                    else sql.execute("INSERT INTO "+TABLE+" VALUES (3, 'Charlie')");
                    var latest=head(fleet);
                    var expected = rapid ? List.of(1L, 2L, 10L, 11L, 12L, 13L, 14L) : List.of(1L, 2L, 3L);
                    var second=await(fleet,latest,objects,scratch,expected);
                    assertThat(latest.snapshot()).isNotEqualTo(parent.snapshot());assertThat(second.index()).isEqualTo(first.index());
                    assertThat(second.generation()).isGreaterThan(first.generation());
                    assertThat(second.files()).hasSizeGreaterThan(first.files().size());
                    // SHOW and original committed output (including epoch) must agree at this exact latest source.
                    try(var show=sql.executeQuery("SHOW INDEXES FROM "+TABLE+" WITH STATUS")){
                        boolean found=false;
                        while(show.next())if("idx_bf".equals(show.getString("index_name"))){
                            assertThat(found).isFalse();found=true;
                            assertThat(show.getString("state")).isEqualTo("READY");
                            assertThat(show.getString("index_id")).isEqualTo(second.index().toString());
                            assertThat(show.getInt("publication_generation")).isEqualTo(second.generation());
                            assertThat(show.getLong("publication_snapshot_id")).isEqualTo(latest.snapshot());
                            assertThat(show.getLong("published_source_objects")).isEqualTo(second.files().size());
                        }
                        assertThat(found).isTrue();
                    }
                    long row=rapid?12:3;
                    try(var rs=sql.executeQuery("SELECT * FROM "+TABLE+" WHERE user_id = "+row)){
                        assertThat(rs.next()).isTrue();assertThat(rs.getLong("user_id")).isEqualTo(row);
                        assertThat(rs.getString("name")).isEqualTo(rapid?"User12":"Charlie");assertThat(rs.next()).isFalse();
                    }
                    var still=fleet.stageAuthority();assertThat(still.meta().commitDrivenBloom(still.coordinator(),"db","commit_source","idx_bf",latest))
                            .contains(second);
                }
                assertThat(fleet.reports().forwardingFailures()).isEmpty();
            }catch(Exception|Error failure){failure.addSuppressed(new IllegalStateException("Original commit diagnostics: "+fleet.retainDiagnostics()));throw failure;}
        }
    }
    /** Only original indexed fleets require non-revocable retained versions; other fixtures keep their defaults. */
    static URI startRetainedMinio(org.testcontainers.containers.GenericContainer<?> minio){
        minio.start();var endpoint=URI.create("http://"+minio.getHost()+":"+minio.getMappedPort(9000));
        try(var objects=client(endpoint)){
            objects.createBucket(r->r.bucket(BUCKET).objectLockEnabledForBucket(true));
            objects.putBucketVersioning(r->r.bucket(BUCKET).versioningConfiguration(v->v.status(BucketVersioningStatus.ENABLED)));
            objects.putObjectLockConfiguration(r->r.bucket(BUCKET).objectLockConfiguration(c->c
                    .objectLockEnabled(ObjectLockEnabled.ENABLED).rule(rule->rule.defaultRetention(
                        retention->retention.mode(ObjectLockRetentionMode.COMPLIANCE).days(1)))));
            var retention=objects.getObjectLockConfiguration(r->r.bucket(BUCKET)).objectLockConfiguration();
            assertThat(retention.rule().defaultRetention().mode()).isEqualTo(ObjectLockRetentionMode.COMPLIANCE);
            assertThat(retention.rule().defaultRetention().days()).isEqualTo(1);
        }
        return endpoint;
    }
    private static S3Client client(URI endpoint){
        return S3Client.builder().endpointOverride(endpoint).forcePathStyle(true).region(Region.US_EAST_1)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin","minioadmin"))).build();
    }
    private static ProcessMetaAuthority.IcebergHead head(IndependentLocalProcesses fleet)throws Exception {
        var auth=fleet.stageAuthority();return auth.meta().iceberg(auth.coordinator(),"lake","db","commit_source");
    }
    private static RemoteRTreeEvidence await(IndependentLocalProcesses fleet,ProcessMetaAuthority.IcebergHead head,S3Client objects,
            Path scratch,List<Long> expected)throws Exception {
        var authority=fleet.stageAuthority();
        var value=Awaitility.await("matching immutable Bloom generation at "+head.snapshot()).atMost(Duration.ofSeconds(90))
                .until(()->authority.meta().commitDrivenBloom(authority.coordinator(),"db","commit_source","idx_bf",head),Optional::isPresent).orElseThrow();
        var byFile = head.members().stream().filter(m -> m.uri().endsWith(".parquet"))
                .collect(java.util.stream.Collectors.toMap(m -> m.uri(), m -> m));
        var observedRows = new ArrayList<Long>();
        assertThat(value.files()).isNotEmpty();
        assertThat(value.files().stream().map(RemoteRTreeEvidence.File::data).toList()).containsExactlyInAnyOrderElementsOf(byFile.keySet());
        for(var file:value.files()){
            var v=file.original();assertThat(v.provider()).isEqualTo(org.pangrova.common.enums.StorageType.S3);
            assertThat(v.matchesLocation(file.artifact(),v.sizeBytes())).isTrue();
            var bytes=objects.getObjectAsBytes(r->r.bucket(BUCKET).key(v.objectKey()).versionId(v.versionId()));
            assertThat(bytes.response().versionId()).isEqualTo(v.versionId());
            byte[] artifact = bytes.asByteArray();
            assertThat(artifact.length).isEqualTo(v.sizeBytes());
            assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(artifact)).isEqualTo(file.sha256());
            var source = byFile.get(file.data());
            var ref = source.revision();
            assertThat(ref.provider()).isEqualTo(v.provider());
            assertThat(ref.matchesLocation(file.data(), ref.sizeBytes())).isTrue();
            var parquet = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(ref.objectKey()).versionId(ref.versionId()));
            assertThat(parquet.response().versionId()).isEqualTo(ref.versionId());
            byte[] original = parquet.asByteArray();
            assertThat(original.length).isEqualTo(ref.sizeBytes());
            assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(original)).isEqualTo(source.sha256());
            var local = Files.write(Files.createTempFile(scratch, "original-", ".parquet"), original);
            observedRows.addAll(CommitDrivenBloomRows.verify(local, artifact, file.rows()));
        }
        assertThat(observedRows).containsExactlyInAnyOrderElementsOf(expected);
        return value;
    }
}
