package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.lance.LanceScalarHistoryRows;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.testing.integration.catalog.OrdinaryAcceptedReadQualification;
import org.pangrova.testing.integration.e2e.speculation.ProcessMetaAuthority.OriginalLance;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.pangrova.worker.jni.NativeLibraryLoader;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercise the actual SQL writer and independently reopen its Meta membership in the Lance SDK. */
public final class PackagedLanceS3Publication {
    private static final ResultProtocol PROTOCOL = ResultProtocol.GRPC_TLS;

    private PackagedLanceS3Publication() {}

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]).toRealPath();
        Path caFile = directory.resolve("s3-test-ca.pem");
        assertThat(System.getenv("PANGROVA_NATIVE_S3_CA_BUNDLE")).isEqualTo(caFile.toString());
        var hash = Sha256Digests.sha256();
        try (var resource = java.util.Objects.requireNonNull(NativeLibraryLoader.class.getClassLoader()
                    .getResourceAsStream(args[3]));
                var input = new java.security.DigestInputStream(resource, hash)) {
            input.transferTo(java.io.OutputStream.nullOutputStream());
        }
        assertThat(HexFormat.of().formatHex(hash.digest())).isEqualTo(args[1]);
        assertThat(LocalRuntimeArtifacts.fromRequiredProperties().nativeSha256()).isEqualTo(args[1]);
        try (var wire = new S3VersionedMultipartFixture(directory, "bucket", "123456789012");
                var trust = wire.trustInIsolatedJvm();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            wire.copyTrustAnchor(caFile);
            var store = directory.resolve("s3.jks");
            wire.writeTrustStore(store, "test-fixture".toCharArray());
            processes.configureOrdinaryS3Tls(caFile, store);
            processes.allowCatalog("lake", "db");
            processes.enableOrdinaryWriteReceipts();
            processes.startCoordinatorAndFirstWorker();
            processes.startSecondWorker();
            processes.enrollOrdinaryWorkers();
            assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                    processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
            var endpoint = wire.endpoint();
            processes.command("CREATE CATALOG lake WITH ('connector'='lance','warehouse'='s3://bucket/warehouse',"
                    + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                    + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='true',"
                    + "'native.storage.s3.access-key'='${ENV:PANGROVA_TEST_ORDINARY_S3_ACCESS}',"
                    + "'native.storage.s3.secret-key'='${ENV:PANGROVA_TEST_ORDINARY_S3_SECRET}')", PROTOCOL);
            processes.command("CREATE SCHEMA IF NOT EXISTS lake.db", PROTOCOL);
            processes.command("CREATE TABLE lake.db.docs (id INTEGER)", PROTOCOL);

            var first = append(processes, wire, "(17),(31),(89),(131)", 1);
            var rows = List.of(17, 31, 89, 131);
            verify(wire, first, directory.resolve("first"), rows);
            int before = wire.requests().size();
            var second = append(processes, wire, "(211),(17),(401),(601)", 2);
            PublishedOssVersions.sameTable(first, second);
            assertThat(second.members()).containsAll(first.members());
            exactRead(wire, first.manifest(), before);
            verify(wire, second, directory.resolve("second"), List.of(17, 31, 89, 131, 211, 17, 401, 601));
            verify(wire, first, directory.resolve("history"), rows);

            processes.command("INSERT OVERWRITE lake.db.docs VALUES (99)", PROTOCOL);
            var replaced = PublishedOssVersions.read(processes);
            PublishedOssVersions.sameTable(second, replaced);
            assertThat(replaced.reference().version()).isEqualTo(3);
            assertThat(first.reference().acceptedOriginRevision()).isOne();
            assertThat(replaced.reference().acceptedOriginRevision()).isEqualTo(first.reference().acceptedOriginRevision());
            assertThat(List.of(first.reference().membershipId(), second.reference().membershipId(),
                    replaced.reference().membershipId())).doesNotHaveDuplicates();
            assertThat(List.of(first.manifest(), second.manifest(), replaced.manifest())).doesNotHaveDuplicates();
            assertThat(wire.requests().stream().filter(request -> request.method().equals("PUT")))
                    .noneMatch(request -> request.path().contains("/_versions/"));
            verify(wire, replaced, directory.resolve("replacement"), List.of(99));
            verify(wire, second, directory.resolve("retained-append"), List.of(17, 31, 89, 131, 211, 17, 401, 601));
            verify(wire, first, directory.resolve("retained-create"), rows);

            // Read through the actual authenticated JDBC session, not the SDK or a journal projection.
            try (var connection = processes.openJdbc(); var query = connection.createStatement()) {
                requireIds(query, 1, 17, 31, 89, 131);
                requireIds(query, 2, 17, 17, 31, 89, 131, 211, 401, 601);
                requireIds(query, 3, 99);
                try (var head = query.executeQuery("SELECT id FROM lake.db.docs ORDER BY id")) {
                    LanceScalarHistoryRows.requireJdbcInt(head, 99);
                }
                requireIds(query, 1, 17, 31, 89, 131);
            }
            var current = PublishedOssVersions.read(processes);
            PublishedOssVersions.sameTable(replaced, current);
            assertThat(current.reference().version()).isEqualTo(3);
            assertThat(current.reference().membershipId()).isEqualTo(replaced.reference().membershipId());
            assertThat(current.manifest()).isEqualTo(replaced.manifest());
        }
    }

    private static void requireIds(java.sql.Statement query, long version, long... expected) throws java.sql.SQLException {
        if (version < 1) throw new IllegalArgumentException("Explicit positive version required");
        try (var rows = query.executeQuery("SELECT id FROM lake.db.docs FOR VERSION AS OF " + version + " ORDER BY id")) {
            LanceScalarHistoryRows.requireJdbcInt(rows, expected);
        }
    }

    private static OriginalLance append(IndependentLocalProcesses processes, S3VersionedMultipartFixture wire,
            String rows, int version) throws Exception {
        int before = wire.requests().size();
        processes.command("INSERT INTO lake.db.docs VALUES " + rows, PROTOCOL);
        var cut = PublishedOssVersions.read(processes);
        assertThat(cut.reference().version()).isEqualTo(version);
        assertThat(cut.members()).hasSize(version);
        var writes = wire.requests().stream().skip(before).filter(request -> request.method().equals("PUT")).toList();
        assertThat(writes).hasSize(4).extracting(S3VersionedMultipartFixture.Request::path).doesNotHaveDuplicates();
        return cut;
    }

    private static void verify(S3VersionedMultipartFixture wire, OriginalLance cut, Path directory,
            List<Integer> rows) throws Exception {
        var base = cut.reference();
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3,
                base.datasetUri(), wire.endpoint(), "us-east-1", Map.of("access-key-id", "fixture",
                        "secret-access-key", "fixture"), Map.of("path-style-access", "true"));
        assertThat(location.revisionScopeSha256()).isEqualTo(base.exactRevisionScopeSha256());
        assertThat(cut.rows()).isEqualTo(rows.size());
        int before = wire.requests().size();
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture"));
        try (var provider = new S3ObjectStoreAccessorProvider(credentials)) {
            var root = OrdinaryAcceptedReadQualification.reopen(base, cut.manifest(), cut.members(), location,
                    provider.accessor(location.profile()), directory);
            assertThat(OrdinaryAcceptedReadQualification.readOfficialRows(root, base.version()))
                    .containsExactlyInAnyOrderElementsOf(rows);
        }
        exactRead(wire, cut.manifest(), before);
        for (var member : cut.members()) exactRead(wire, member, before);
        assertThat(wire.requests().stream().skip(before)).noneMatch(request -> request.method().equals("PUT"));
    }

    private static void exactRead(S3VersionedMultipartFixture wire, ExactReceipt receipt, int before) throws Exception {
        var id = receipt.revision();
        var stored = wire.historicalObject(id.objectKey(), id.versionId()).orElseThrow();
        assertThat(stored.bytes()).isEqualTo(id.sizeBytes());
        assertThat(stored.sha256()).isEqualTo(receipt.sha256());
        assertThat(wire.requests().stream().skip(before)).anyMatch(request -> request.method().equals("GET")
                && request.path().equals("/bucket/" + id.objectKey())
                && request.query() != null && request.query().contains("versionId=" + id.versionId()));
    }
}
