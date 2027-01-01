package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.testing.integration.catalog.OrdinaryAcceptedReadQualification;
import org.pangrova.testing.integration.catalog.OrdinaryPublicationNativeQualification.CompactionInput;
import org.pangrova.testing.integration.e2e.speculation.ProcessMetaAuthority.OriginalLance;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Observe each accepted publication before issuing the next SQL operation against the same running deployment. */
record PublishedOssVersions(IndependentLocalProcesses processes, TestTlsAuthority ca, String endpoint,
                            boolean scalar, OriginalLance initial, OriginalLance append) {
    private static final List<Integer> FIRST = List.of(17, 31, 89, 131);
    private static final List<Integer> BOTH = List.of(17, 31, 89, 131, 211, 17, 401, 601);
    private static final ResultProtocol PROTOCOL = ResultProtocol.GRPC_TLS;

    static PublishedOssVersions create(IndependentLocalProcesses processes, TestTlsAuthority ca,
            OssVersionedObjectFixture wire, boolean scalar, Path root) throws Exception {
        var endpoint = wire.endpoint();
        processes.command("CREATE CATALOG lake WITH ('connector'='lance','warehouse'='oss://bucket/warehouse',"
                + "'native.storage.oss.endpoint'='" + endpoint + "','native.storage.oss.region'='cn-hangzhou',"
                + "'native.storage.oss.path-style-access'='true','native.storage.oss.tls-enabled'='true',"
                + "'native.storage.oss.access-key'='${ENV:PANGROVA_TEST_ORDINARY_OSS_ACCESS}',"
                + "'native.storage.oss.secret-key'='${ENV:PANGROVA_TEST_ORDINARY_OSS_SECRET}',"
                + "'native.storage.oss.sse-type'='AES256')", PROTOCOL);
        processes.command("CREATE SCHEMA IF NOT EXISTS lake.db", PROTOCOL);
        processes.command("CREATE TABLE lake.db.docs (id " + (scalar ? "BIGINT" : "INTEGER") + ")", PROTOCOL);
        assertThat(processes.executeSql("DROP SCHEMA lake.db", PROTOCOL).exitCode()).isNotZero();
        processes.command("INSERT INTO lake.db.docs VALUES (17),(31),(89),(131)", PROTOCOL);
        var first = read(processes);
        assertThat(first.reference().version()).isOne();
        assertThat(first.rows()).isEqualTo(FIRST.size());
        processes.command("INSERT INTO lake.db.docs VALUES (211),(17),(401),(601)", PROTOCOL);
        var second = read(processes);
        sameTable(first, second);
        assertThat(second.reference().version()).isEqualTo(2);
        assertThat(second.rows()).isEqualTo(BOTH.size());
        assertThat(second.members()).containsAll(first.members()).hasSizeGreaterThan(first.members().size());
        var history = new PublishedOssVersions(processes, ca, endpoint, scalar, first, second);
        history.verifyHistory(root.resolve("published"));
        return history;
    }

    CompactionInput input() {
        return new CompactionInput(initial.reference(), append.reference(), initial.members(), append.members(), BOTH);
    }

    static void sameTable(OriginalLance left, OriginalLance right) {
        assertThat(right.table()).isEqualTo(left.table());
        var expected = left.reference();
        var actual = right.reference();
        assertThat(actual.deployment()).isEqualTo(expected.deployment());
        assertThat(actual.tableId()).isEqualTo(expected.tableId());
        assertThat(actual.tenant()).isEqualTo(expected.tenant());
        assertThat(actual.datasetUri()).isEqualTo(expected.datasetUri());
        assertThat(actual.generation()).isEqualTo(expected.generation());
        assertThat(actual.schemaSha256()).containsExactly(expected.schemaSha256());
        assertThat(actual.exactRevisionScopeSha256()).isEqualTo(expected.exactRevisionScopeSha256());
    }

    static OriginalLance read(IndependentLocalProcesses processes) throws Exception {
        var authority = processes.stageAuthority();
        return authority.meta().lance(authority.coordinator(), "lake", "db", "docs");
    }

    OriginalLance current(long version) throws Exception {
        var current = read(processes);
        sameTable(append, current);
        assertThat(current.reference().version()).isEqualTo(version);
        return current;
    }

    void verifyHistory(Path directory) throws Exception {
        java.nio.file.Files.createDirectory(directory);
        verify(initial, FIRST, directory.resolve("first"));
        verify(append, BOTH, directory.resolve("second"));
    }

    private void verify(OriginalLance cut, List<Integer> expected, Path directory) throws Exception {
        var root = reopen(cut, directory);
        long version = cut.reference().version();
        if (scalar) {
            assertThat(OrdinaryAcceptedReadQualification.readOfficialI64Rows(root, version))
                    .containsExactlyInAnyOrderElementsOf(expected.stream().map(Integer::longValue).toList());
        } else {
            assertThat(OrdinaryAcceptedReadQualification.readOfficialRows(root, version))
                    .containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    Map<Long, Integer> stableRows(Path directory, long version, long rows) throws Exception {
        var cut = current(version);
        assertThat(cut.rows()).isEqualTo(rows);
        return OrdinaryAcceptedReadQualification.stableRows(reopen(cut, directory), version, rows);
    }

    private Path reopen(OriginalLance cut, Path directory) throws Exception {
        var base = cut.reference();
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS,
                base.datasetUri(), endpoint, "cn-hangzhou", Map.of("access-key-id", "fixture",
                        "secret-access-key", "fixture"), Map.of("path-style-access", "true", "sse-type", "AES256"));
        assertThat(location.revisionScopeSha256()).isEqualTo(base.exactRevisionScopeSha256());
        try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                TestHttpsEndpoint.trustContext(ca.root()))) {
            return OrdinaryAcceptedReadQualification.reopen(base, cut.manifest(), cut.members(), location,
                    provider.accessor(location.profile()), directory);
        }
    }
}
