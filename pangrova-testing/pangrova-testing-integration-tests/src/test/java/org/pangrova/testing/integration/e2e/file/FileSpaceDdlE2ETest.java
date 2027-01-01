package org.pangrova.testing.integration.e2e.file;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.integration.e2e.PangrovaE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Authenticated SQL -> parser/dispatch -> Meta authority -> client results. */
@E2ETest
class FileSpaceDdlE2ETest extends PangrovaE2ETestBase {
    private static final String CATALOG = "file_space_catalog";
    private static final String SCHEMA = "default";
    private static final String PREFIX = CATALOG + "." + SCHEMA + ".";

    @TempDir
    Path files;
    private String name;
    private static final String ROLE = "file-sql-user";
    private MetaFileFixture fileAuthority;
    private FileSpaceRegistry registry;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA,
                icebergWarehouse().toString()));
    }

    @BeforeEach
    void authority(TestInfo info) throws Exception {
        name = "files_" + info.getTestMethod().orElseThrow().getName().toLowerCase(java.util.Locale.ROOT);
        fileAuthority = MetaFileFixture.sql(files);
        fileAuthority.startControlPlane(coordinatorHttpServer.getPort());
        registry = fileAuthority.spaces();
        installAuthority();
    }

    private void installAuthority() {
        configureFileAuthority(fileAuthority);
    }

    @AfterEach
    void cleanup() throws Exception {
        try (var authority = fileAuthority) {
            configureFileAuthority(null);
        }
    }

    @Test
    void independentNamespacesPersistThroughDispatcherRebuild() {
        String qualified = PREFIX + name;
        executeDdl("CREATE VOLUME " + qualified + " COMMENT 'volume comment'");
        executeDdl("CREATE STAGE " + qualified + " COMMENT = 'stage comment'");
        assertThat(executeQuery("DESCRIBE VOLUME " + qualified))
                .anyMatch(row -> "volume comment".equals(row.getRaw("comment")));
        assertThat(executeQuery("DESCRIBE STAGE " + qualified))
                .anyMatch(row -> "stage comment".equals(row.getRaw("comment")));

        executeDdl("ALTER VOLUME " + qualified + " SET COMMENT 'changed'");
        executeDdl("ALTER STAGE " + qualified + " SET DIRECTORY = (ENABLE = TRUE)");
        installAuthority();
        assertThat(registry.find(FileSpaceType.VOLUME, CATALOG, SCHEMA, name).orElseThrow().comment())
                .isEqualTo("changed");
        assertThat(executeQuery("SHOW VOLUMES IN " + CATALOG + "." + SCHEMA))
                .anyMatch(row -> name.equals(row.getRaw("name")));
        assertThat(executeQuery("SHOW STAGES IN " + CATALOG + "." + SCHEMA))
                .anyMatch(row -> name.equals(row.getRaw("name")));
        executeDdl("ALTER VOLUME " + qualified + " RENAME TO " + name + "_renamed");
        executeDdl("DROP STAGE " + qualified);
        assertThat(registry.find(FileSpaceType.STAGE, CATALOG, SCHEMA, name)).isEmpty();
        assertThat(registry.find(FileSpaceType.VOLUME, CATALOG, SCHEMA, name + "_renamed"))
                .isPresent();
    }

    @Test
    void externalCreationRequiresDedicatedPrivilegeAndDropRetainsBytes() throws Exception {
        Path source = files.resolve("source.bin");
        Files.writeString(source, "externally owned bytes");
        String ddl = "CREATE EXTERNAL VOLUME " + PREFIX + name
                + " LOCATION '" + files.toUri() + "' STORAGE_PROFILE 'external-files'";
        assertThat(executeExpectingError(ddl)).contains("CREATE_EXTERNAL_VOLUME");
        assertThat(registry.find(FileSpaceType.VOLUME, CATALOG, SCHEMA, name)).isEmpty();
        fileAuthority.change(true, "SCHEMA", SCHEMA, ROLE, "CREATE_EXTERNAL_VOLUME");
        executeDdl(ddl);
        executeDdl("DROP VOLUME " + PREFIX + name);
        assertThat(Files.readString(source)).isEqualTo("externally owned bytes");

        executeDdl("CREATE EXTERNAL STAGE " + PREFIX + name
                + " URL = '" + files.toUri() + "' STORAGE_PROFILE = 'external-files'");
        executeDdl("DROP STAGE " + PREFIX + name);
        assertThat(Files.readString(source)).isEqualTo("externally owned bytes");
    }

    @Test
    void revocationHidesMetadataAndRejectsMutationBeforePersistence() throws Exception {
        executeDdl("CREATE VOLUME " + PREFIX + name);
        fileAuthority.change(false, "SCHEMA", SCHEMA, ROLE, "CREATE_VOLUME", "READ_VOLUME", "MANAGE_VOLUME");
        assertThat(executeExpectingError("CREATE VOLUME " + PREFIX + name + "_denied"))
                .contains("CREATE_VOLUME");
        assertThat(executeExpectingError("ALTER VOLUME " + PREFIX + name + " SET COMMENT 'forged'"))
                .contains("MANAGE_VOLUME");
        assertThat(executeExpectingError("DROP VOLUME " + PREFIX + name)).contains("MANAGE_VOLUME");
        assertThat(executeQuery("SHOW VOLUMES IN " + CATALOG + "." + SCHEMA)).isEmpty();
        assertThat(registry.find(FileSpaceType.VOLUME, CATALOG, SCHEMA, name).orElseThrow().comment())
                .isEmpty();
        assertThat(registry.find(FileSpaceType.VOLUME, CATALOG, SCHEMA, name + "_denied")).isEmpty();
    }

    @Test
    void refreshPublishesWorkerMetadataAndSubpathDeletionThroughSql() throws Exception {
        var profiles = fileAuthority.profiles();
        String profile = name + "_profile";
        assertThat(profiles.createIfAbsent(new org.pangrova.filesystem.api.profile.StorageProfile(profile,
                org.pangrova.common.enums.StorageType.LOCAL, files.toString(), "", "", "",
                java.util.Map.of(), java.util.Map.of()))).isTrue();
        try {
            executeDdl("CREATE STAGE " + PREFIX + name + " STORAGE_PROFILE = '" + profile
                    + "' DIRECTORY = (ENABLE = TRUE)");
            var stage = registry.find(FileSpaceType.STAGE, CATALOG, SCHEMA, name).orElseThrow();
            Path root = files.resolve(org.pangrova.file.api.space.FileSpaceLayout.managedBaseKey(stage));
            Files.createDirectories(root.resolve("images"));
            Files.writeString(root.resolve("images/old.txt"), "old");
            var modified = java.time.Instant.parse("2001-02-03T04:05:06Z");
            Files.setLastModifiedTime(root.resolve("images/old.txt"),
                    java.nio.file.attribute.FileTime.from(modified));
            Files.writeString(root.resolve("keep.txt"), "keep");
            executeDdl("ALTER STAGE " + PREFIX + name + " REFRESH");
            var index = fileAuthority.directory(e2eUserIdentity());
            assertThat(index.page(stage, null, 100)).extracting(org.pangrova.filesystem.api.object.FileStat::path)
                    .containsExactly("images/old.txt", "keep.txt");
            assertThat(index.page(stage, null, 100).get(0).size()).isEqualTo(3);
            assertThat(index.page(stage, null, 100).get(0).lastModified()).isEqualTo(modified);
            assertThat(index.page(stage, null, 100).get(0).md5()).isNull();
            assertThat(index.page(stage, null, 100).get(0).etag()).hasSize(64);

            Files.delete(root.resolve("images/old.txt"));
            Files.writeString(root.resolve("images/new.txt"), "new bytes");
            executeDdl("ALTER STAGE " + PREFIX + name + " REFRESH SUBPATH = 'images/'");
            installAuthority();
            assertThat(index.page(stage, null, 100)).extracting(org.pangrova.filesystem.api.object.FileStat::path)
                    .containsExactly("images/new.txt", "keep.txt");
            var readOnly = new UserIdentity("e2e-second-user", java.util.Set.of(),
                    java.util.Map.of("tenant_id", e2eTenantId()), java.time.Instant.now());
            var observer = fileAuthority.directory(readOnly);
            assertThatThrownBy(() -> fileAuthority.authorization().checkCanManageStage(readOnly, CATALOG, SCHEMA, name))
                    .hasMessageContaining("OWNER");
            // OWNER is an imported right. Withdraw membership to invalidate it for the original subject.
            fileAuthority.change(false, "TENANT", E2E_USER_PRINCIPAL, ROLE, "MEMBER");
            Files.writeString(root.resolve("unauthorized.txt"), "outside new snapshot");
            assertThat(executeExpectingError("ALTER STAGE " + PREFIX + name + " REFRESH"))
                    .containsIgnoringCase("tenant");
            assertThatThrownBy(() -> index.page(stage, null, 100))
                    .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
            assertThat(observer.page(stage, null, 100)).extracting(org.pangrova.filesystem.api.object.FileStat::path)
                    .containsExactly("images/new.txt", "keep.txt");
        } finally {
            profiles.unregister(profile);
        }
    }

    @Test
    void managedRenameKeepsFilesAndNameReuseCannotExposeThem() throws Exception {
        var profiles = fileAuthority.profiles();
        String profile = name + "_profile";
        assertThat(profiles.createIfAbsent(new org.pangrova.filesystem.api.profile.StorageProfile(profile,
                org.pangrova.common.enums.StorageType.LOCAL, files.toString(), "", "", "",
                java.util.Map.of(), java.util.Map.of()))).isTrue();
        String original = PREFIX + name;
        String renamed = original + "_renamed";
        String options = " STORAGE_PROFILE = '" + profile + "'";
        try {
            executeDdl("CREATE STAGE " + original + options);
            var stage = registry.find(FileSpaceType.STAGE, CATALOG, SCHEMA, name).orElseThrow();
            Path root = files.resolve(stage.managedRoot());
            Files.createDirectories(root);
            Files.writeString(root.resolve("kept.txt"), "original namespace bytes");
            assertThat(executeQuery("LIST @" + original)).hasSize(1);
            executeDdl("ALTER STAGE " + original + " RENAME TO " + name + "_renamed");
            installAuthority();
            assertThat(executeQuery("LIST @" + renamed))
                    .singleElement().satisfies(row -> assertThat(row.getRaw("name"))
                            .isEqualTo("@" + renamed + "/kept.txt"));
            Files.writeString(root.resolve("remove.txt"), "remove only this object");
            fileAuthority.change(true, "STAGE", name + "_renamed", ROLE, "WRITE_STAGE");
            assertThat(executeQuery("REMOVE @" + renamed + "/remove.txt"))
                    .singleElement().satisfies(row -> assertThat(row.getRaw("result")).isEqualTo("removed"));
            assertThat(root.resolve("remove.txt")).doesNotExist();
            assertThat(root.resolve("kept.txt")).exists();
            executeDdl("CREATE STAGE " + original + options);
            assertThat(executeQuery("LIST @" + original)).isEmpty();
            executeDdl("DROP STAGE " + renamed);
            executeDdl("CREATE STAGE " + renamed + options);
            assertThat(executeQuery("LIST @" + renamed)).isEmpty();
            assertThat(Files.readString(root.resolve("kept.txt"))).isEqualTo("original namespace bytes");
        } finally {
            profiles.unregister(profile);
        }
    }
}
