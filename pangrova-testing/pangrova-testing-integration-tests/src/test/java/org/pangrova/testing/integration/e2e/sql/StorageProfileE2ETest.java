/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.testing.integration.e2e.sql;

import org.pangrova.types.value.TypedRow;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.integration.e2e.PangrovaE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Full-stack E2E tests for Storage Profile management through SQL.
 *
 * <p>Validates CREATE STORAGE PROFILE, DROP STORAGE PROFILE,
 * and SHOW STORAGE PROFILES statements.</p>
 */
@E2ETest
@DisplayName("Storage Profile Full-Stack E2E")
class StorageProfileE2ETest extends PangrovaE2ETestBase {

    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";
    private static final String ROLE = "file-sql-user";
    @TempDir Path directory;
    private MetaFileFixture authority;
    private String profileName;

    @AfterEach
    void restoreSharedProfileFixture() throws Exception {
        try (var isolated = authority) {
            configureFileAuthority(null);
        }
    }

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(
                CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    @BeforeEach
    void assignProfileName(TestInfo info) throws Exception {
        String method = info.getTestMethod().map(m -> m.getName()).orElse("unknown");
        profileName = "sp_" + method.toLowerCase(java.util.Locale.ROOT) + "_" + System.nanoTime();
        authority = MetaFileFixture.sql(directory);
        authority.startControlPlane(coordinatorHttpServer.getPort());
        configureFileAuthority(authority);
        manage(true, profileName);
    }

    private void manage(boolean grant, String name) throws Exception {
        authority.change(grant, "STORAGE_PROFILE", name, ROLE, "MANAGE_STORAGE_PROFILE");
    }

    @Test
    @DisplayName("Authenticated SQL without profile management grant cannot create or drop")
    void profileManagementDeniedBeforeRegistryMutation() throws Exception {
        String deniedName = profileName + "_denied";
        try {
            executeDdl("CREATE STORAGE PROFILE " + profileName
                    + " WITH ('type'='S3', 'bucket'='secured')");
            manage(false, profileName);
            assertThat(executeExpectingError("CREATE STORAGE PROFILE " + deniedName
                    + " WITH ('type'='S3', 'bucket'='forbidden')"))
                    .contains("MANAGE_STORAGE_PROFILE");
            assertThat(executeExpectingError("DROP STORAGE PROFILE IF EXISTS " + profileName))
                    .contains("MANAGE_STORAGE_PROFILE");
            List<TypedRow> rows = executeQuery("SHOW STORAGE PROFILES");
            assertThat(rows).noneMatch(r -> profileName.equals(r.getRaw("name")));
            assertThat(rows).noneMatch(r -> deniedName.equals(r.getRaw("name")));
        } finally {
            assertThat(authority.profiles().getCurrentRevision(deniedName)).isEmpty();
            authority.profiles().unregister(profileName);
        }
    }

    @Test
    @DisplayName("SHOW returns only profiles with explicit visibility, without granting mutation")
    void showFiltersProfilesByExactReadGrant() throws Exception {
        String hiddenName = profileName + "_hidden";
        manage(true, hiddenName);
        try {
            executeDdl("CREATE STORAGE PROFILE " + profileName
                    + " WITH ('type'='S3', 'bucket'='visible-bucket')");
            executeDdl("CREATE STORAGE PROFILE " + hiddenName
                    + " WITH ('type'='S3', 'bucket'='hidden-bucket')");
            manage(false, profileName);
            manage(false, hiddenName);
            authority.change(true, "STORAGE_PROFILE", profileName, ROLE, "VIEW_STORAGE_PROFILE");
            List<TypedRow> rows = executeQuery("SHOW STORAGE PROFILES");
            assertThat(rows).anyMatch(r -> profileName.equals(r.getRaw("name"))
                    && "visible-bucket".equals(r.getRaw("bucket")));
            assertThat(rows).noneMatch(r -> hiddenName.equals(r.getRaw("name"))
                    || "hidden-bucket".equals(r.getRaw("bucket")));
            assertThat(executeExpectingError("DROP STORAGE PROFILE " + profileName))
                    .contains("MANAGE_STORAGE_PROFILE");
        } finally {
            authority.profiles().unregister(profileName);
            authority.profiles().unregister(hiddenName);
        }
    }

    @Test
    @DisplayName("Profile definitions survive dispatcher rebuild and retain exact historical identity")
    void durableProfileRevisionSurvivesDispatcherRebuildAndRecreation() {
        var registry = authority.profiles();
        try {
            executeDdl("CREATE STORAGE PROFILE " + profileName
                    + " WITH ('type'='S3', 'bucket'='old-bucket', 'prefix'='data/')");
            var old = registry.getCurrentRevision(profileName).orElseThrow();
            executeDdl("CREATE STORAGE PROFILE IF NOT EXISTS " + profileName
                    + " WITH ('type'='S3', 'bucket'='forged-bucket')");
            assertThat(registry.getCurrentRevision(profileName)).contains(old);
            assertThat(executeExpectingError("CREATE STORAGE PROFILE " + profileName
                    + " WITH ('type'='S3', 'bucket'='forged-bucket')"))
                    .contains("already exists");
            configureFileAuthority(authority);
            assertThat(executeQuery("SHOW STORAGE PROFILES"))
                    .anyMatch(row -> profileName.equals(row.getRaw("name"))
                            && "old-bucket".equals(row.getRaw("bucket")));
            executeDdl("DROP STORAGE PROFILE " + profileName);
            executeDdl("CREATE STORAGE PROFILE " + profileName
                    + " WITH ('type'='S3', 'bucket'='new-bucket', 'prefix'='data/')");
            var replacement = registry.getCurrentRevision(profileName).orElseThrow();
            assertThat(replacement.incarnationId()).isNotEqualTo(old.incarnationId());
            assertThat(registry.findRevision(profileName, old.incarnationId(), old.revision()))
                    .contains(old);
            assertThat(registry.findRevision(profileName, replacement.incarnationId(), replacement.revision()))
                    .contains(replacement);
        } finally {
            executeDdl("DROP STORAGE PROFILE IF EXISTS " + profileName);
        }
    }

    @Nested
    @DisplayName("CREATE STORAGE PROFILE")
    class CreateStorageProfile {

        @Test
        @DisplayName("CREATE STORAGE PROFILE with S3 config syntax accepted")
        void createProfileS3() {
            String sql = "CREATE STORAGE PROFILE " + profileName
                    + " WITH ('type'='S3', 'bucket'='my-bucket', 'region'='us-east-1')";
            executeDdl(sql);
            // Verify profile appears in SHOW
            List<TypedRow> rows = executeQuery("SHOW STORAGE PROFILES");
            assertThat(rows).anyMatch(r -> profileName.equals(r.getRaw("name")));
            executeDdl("DROP STORAGE PROFILE IF EXISTS " + profileName);
        }

        @Test
        @DisplayName("CREATE STORAGE PROFILE with GCS config")
        void createProfileGcs() {
            String sql = "CREATE STORAGE PROFILE " + profileName
                    + " WITH ('type'='GCS', 'bucket'='my-gcs-bucket', 'project'='my-project')";
            executeDdl(sql);
            List<TypedRow> rows = executeQuery("SHOW STORAGE PROFILES");
            assertThat(rows).anyMatch(r -> profileName.equals(r.getRaw("name")));
            executeDdl("DROP STORAGE PROFILE IF EXISTS " + profileName);
        }
    }

    @Nested
    @DisplayName("DROP STORAGE PROFILE")
    class DropStorageProfile {

        @Test
        @DisplayName("DROP STORAGE PROFILE syntax accepted")
        void dropProfile() {
            // First create, then drop
            executeDdl("CREATE STORAGE PROFILE " + profileName
                    + " WITH ('type'='S3', 'bucket'='drop-test', 'region'='us-west-2')");
            executeDdl("DROP STORAGE PROFILE " + profileName);
            // Verify profile is gone
            List<TypedRow> rows = executeQuery("SHOW STORAGE PROFILES");
            assertThat(rows).noneMatch(r -> profileName.equals(r.getRaw("name")));
        }

        @Test
        @DisplayName("DROP STORAGE PROFILE IF EXISTS does not error")
        void dropProfileIfExists() {
            // DROP IF EXISTS for non-existent profile should succeed silently
            executeDdl("DROP STORAGE PROFILE IF EXISTS " + profileName);
        }
    }

    @Nested
    @DisplayName("SHOW STORAGE PROFILES")
    class ShowStorageProfiles {

        @Test
        @DisplayName("SHOW STORAGE PROFILES syntax accepted")
        void showProfiles() {
            List<TypedRow> rows = executeQuery("SHOW STORAGE PROFILES");
            assertThat(rows).isNotNull();
        }
    }
}
