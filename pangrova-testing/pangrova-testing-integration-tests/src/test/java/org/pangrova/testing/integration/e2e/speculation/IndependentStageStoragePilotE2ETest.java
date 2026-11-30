package org.pangrova.testing.integration.e2e.speculation;

import java.util.Set;
import java.util.Map;
import java.util.HashSet;
import java.util.HexFormat;
import java.security.MessageDigest;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import org.pangrova.common.json.JsonMapperFactory;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import static org.assertj.core.api.Assertions.assertThat;

/** Public Stage/import/SQL/Flight through independent production services and real versioned MinIO. */
@E2ETest
@Tag("multimodal-storage")
class IndependentStageStoragePilotE2ETest extends ContainerTestBase {
    @Test
    void installedPythonMulticorpusPilotPreservesExactVersionedBytesAndManagedRows() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses()) {
            try {
                processes.allowCatalog("lance_pilot");
                processes.configureStageStorage(storage);
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", ResultProtocol.GRPC_TLS);
                processes.startSecondWorker();
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                var db = processes.metadataDataSource();
                var profiles = new JdbcStorageProfileRegistry(db);
                assertThat(profiles.createIfAbsent(storage.sourceProfile())).isTrue();
                var grants = new JdbcGrantStore(db);
                for (Privilege privilege : Set.of(Privilege.READ_STORAGE_PROFILE, Privilege.VIEW_STORAGE_PROFILE)) {
                    grants.addGrant(PrivilegeGrant.of("spec_process_operator", privilege, "STORAGE_PROFILE",
                            IndependentStageStorage.PROFILE, null, null, null));
                }
                processes.command("CREATE EXTERNAL STAGE spec_catalog.default.landing URL = '"
                        + storage.stageLocation() + "' STORAGE_PROFILE = '" + IndependentStageStorage.PROFILE + "'",
                        ResultProtocol.GRPC_TLS);
                var stage = new JdbcFileSpaceRegistry(db).find(FileSpaceType.STAGE,
                        "spec_catalog", "default", "landing").orElseThrow();
                processes.command("CREATE CATALOG lance_pilot WITH ('connector'='lance','warehouse'='"
                        + processes.warehouse().resolve("lance").toString().replace("'", "''") + "')",
                        ResultProtocol.GRPC_TLS);
                processes.command("CREATE SCHEMA IF NOT EXISTS lance_pilot.default", ResultProtocol.GRPC_TLS);
                processes.command("CREATE TABLE lance_pilot.default.imported (attachment FILE MANAGED)",
                        ResultProtocol.GRPC_TLS);
                var destination = new JdbcTableControlStore(db).find("lance_pilot", "default", "imported")
                        .orElseThrow();
                var evidence = processes.runStageStoragePilot(stage.id(), destination.tableId());
                // A fresh SDK exercised real Stage and SQL paths; verify provider receipts independently.
                var versions = storage.objects().listObjectVersionsPaginator(request -> request
                        .bucket(storage.sourceBucket()).prefix("input/")).versions().stream().toList();
                assertThat(versions).hasSize(8).allSatisfy(version ->
                        assertThat(version.versionId()).isNotBlank().isNotEqualTo("null"));
                var managed = storage.objects().listObjectVersionsPaginator(request -> request
                        .bucket(storage.managedBucket()).prefix("managed-file/")).versions().stream().toList();
                assertThat(managed).hasSize(8).allSatisfy(version ->
                        assertThat(version.versionId()).isNotBlank().isNotEqualTo("null"));
                var sourceDigests = new HashSet<String>();
                for (var version : versions) sourceDigests.add(exactDigest(storage, storage.sourceBucket(), version));
                var managedDigests = new HashSet<String>();
                for (var version : managed) {
                    String digest = exactDigest(storage, storage.managedBucket(), version);
                    assertThat(version.key()).endsWith("/" + digest);
                    managedDigests.add(digest);
                }
                assertThat(sourceDigests).hasSize(8).containsExactlyInAnyOrderElementsOf(managedDigests);
                JsonMapperFactory.shared().writeValue(evidence.resolve("provider.json").toFile(), Map.of(
                        "sourceVersions", versions.size(), "managedVersions", managed.size(),
                        "sourceBytes", versions.stream().mapToLong(version -> version.size()).sum(),
                        "managedBytes", managed.stream().mapToLong(version -> version.size()).sum(),
                        "sourceVersioning", "Enabled", "managedVersioning", "Enabled",
                        "exactVersionDigestsMatch", true));
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Stage pilot diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static String exactDigest(IndependentStageStorage storage, String bucket, ObjectVersion version)
            throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        long bytes = 0;
        try (var input = storage.objects().getObject(request -> request.bucket(bucket).key(version.key())
                .versionId(version.versionId()))) {
            assertThat(input.response().versionId()).isEqualTo(version.versionId());
            byte[] buffer = new byte[64 * 1024];
            int count;
            while ((count = input.read(buffer)) != -1) {
                digest.update(buffer, 0, count);
                bytes = Math.addExact(bytes, count);
            }
        }
        assertThat(bytes).isEqualTo(version.size());
        return HexFormat.of().formatHex(digest.digest());
    }

}
