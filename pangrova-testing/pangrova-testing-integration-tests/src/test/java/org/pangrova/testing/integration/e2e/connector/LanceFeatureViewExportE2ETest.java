package org.pangrova.testing.integration.e2e.connector;


import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.lance.LanceTableHandle;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.testing.testkit.security.policy.MutableGrantStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.types.value.TypedRow;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.integration.e2e.PangrovaE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Authenticated SQL to real Worker/JNI export, persisted publication and policy-filtered artifact bytes. */
@E2ETest
class LanceFeatureViewExportE2ETest extends PangrovaE2ETestBase {
    private static final String CATALOG = "lance_feature_export";
    private InMemoryRoleStore roles;
    private org.pangrova.persistence.security.api.rowfilter.RowPolicyStore policies;
    private org.pangrova.persistence.security.api.mask.EnrichedColumnMaskStore masks;
    private String role;
    private String sourceSchema;
    private String tenant;

    @Override protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(new ConnectorTestConfig(CATALOG, "default", "lance", Map.of(
                "warehouse", tempDir.resolve("lance-feature-warehouse").toString())));
    }

    @AfterEach void releaseTestRole() {
        if (roles != null) {
            clearFeatureSecurity();
            roles.dropRole(role);
        }
    }

    @Test void consecutiveNativeWritesKeepTheTaskPoolEmptyUntilDriversStart() {
        String schema = "write_start_" + UUID.randomUUID().toString().replace("-", "");
        String source = CATALOG + "." + schema + ".customers";
        executeDdl("CREATE SCHEMA " + CATALOG + "." + schema);
        executeDdl("CREATE TABLE " + source + " (customer_id BIGINT, secret VARCHAR)");
        for (int id = 1; id <= 16; id++) {
            executeDml("INSERT INTO " + source + " VALUES (" + id + ", 'customer-" + id + "')");
        }
        assertThat(executeQuery("SELECT COUNT(*) AS cnt FROM " + source).get(0).getLong("cnt"))
                .isEqualTo(16L);
    }

    @Test void materializationRecompilesCurrentPoliciesAndExportsOnlyTheExactHistoricalSnapshot() throws Exception {
        sourceSchema = "source_" + UUID.randomUUID().toString().replace("-", "");
        String source = CATALOG + "." + sourceSchema + ".customers";
        String view = CATALOG + ".default.features_" + UUID.randomUUID().toString().replace("-", "");
        executeDdl("CREATE SCHEMA " + CATALOG + "." + sourceSchema);
        executeDdl("CREATE TABLE " + source + " (customer_id BIGINT, event_ts TIMESTAMP, secret VARCHAR)");
        executeDml("INSERT INTO " + source + " VALUES "
                + "(1, TIMESTAMP '2025-01-01 00:00:00', 'private-one'),"
                + "(2, TIMESTAMP '2025-01-02 00:00:00', 'private-two'),"
                + "(3, TIMESTAMP '2025-01-03 00:00:00', 'private-three')");
        long snapshot = table().version();
        executeDml("INSERT INTO " + source + " VALUES (4, TIMESTAMP '2025-01-04 00:00:00', 'newer')");
        configurePolicies(2, "'hidden'");
        String definition = definition(source);
        String forged = definition.replace("\"lineage\":[\"" + source + "\"]", "\"lineage\":[\"other.raw.rows\"]");
        assertThat(executeExpectingError("CREATE FEATURE VIEW " + view + " VERSION 1 AS '" + forged + "'"))
                .contains("lineage");
        executeDdl("CREATE FEATURE VIEW " + view + " VERSION 1 AS '" + definition + "'");
        TypedRow first = executeQuery("MATERIALIZE FEATURE VIEW " + view + " VERSION 1 SNAPSHOT '" + snapshot + "'")
                .get(0);
        assertThat(readPublished(first, snapshot)).containsExactlyInAnyOrder("2:hidden", "3:hidden");
        replacePolicies(3, "'current-mask'");
        TypedRow second = executeQuery("MATERIALIZE FEATURE VIEW " + view + " VERSION 1 SNAPSHOT '" + snapshot + "'")
                .get(0);
        assertThat(second.getString("generation")).isNotEqualTo(first.getString("generation"));
        assertThat(readPublished(second, snapshot)).containsExactly("3:current-mask");
        replacePolicies(100, "'empty-mask'");
        TypedRow empty = executeQuery("MATERIALIZE FEATURE VIEW " + view + " VERSION 1 SNAPSHOT '" + snapshot + "'")
                .get(0);
        assertThat(readPublished(empty, snapshot)).isEmpty();
        assertThat(executeExpectingError("CREATE FEATURE VIEW " + view + "_forged VERSION 1 AS '"
                + definition.replace("\"source_query\":", "\"source_plan_base64\":\"AQID\",\"source_query\":") + "'"))
                .contains("source_plan_base64");
        executeDdl("CREATE FEATURE VIEW " + view + "_limit VERSION 1 AS '"
                + definition.replace("FROM " + source, "FROM " + source + " LIMIT 1") + "'");
        var limited = fileAuthorityFixture().features()
                .findFeatureView(new org.pangrova.ai.control.feature.FeatureCatalogStore.FeatureViewId(
                        tenant, CATALOG, "default", view.substring(view.lastIndexOf('.') + 1) + "_limit"), 1)
                .orElseThrow();
        assertThat(limited.sourceQuery()).contains("LIMIT 1");
        assertThat(limited.definitionJson()).doesNotContain("source_plan_base64");

    }

    private void configurePolicies(int minimum, String mask) {
        var session = authenticatedCatalogSession(CATALOG);
        tenant = session.getProperties().get("tenant_id");
        var selection = fileAuthorityFixture().tenantAdmission().resolveTenant(e2eUserIdentity(),
                ignored -> new org.pangrova.query.lifecycle.TenantAdmissionPort.LocalUsage(0, 0));
        selection.requireQuota();
        assertThat(selection.tenantId()).isEqualTo(tenant);
        roles = new InMemoryRoleStore();
        role = "feature_" + UUID.randomUUID();
        roles.createRole(Role.of(role));
        roles.grantRoleToUser(UserRoleAssignment.of(session.getUser(), role));
        var grants = new MutableGrantStore();
        grants.addGrant(PrivilegeGrant.of(role, Privilege.ALL, "SCHEMA", CATALOG, "default", null, null));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE", CATALOG, sourceSchema, "customers", null));
        policies = new org.pangrova.metadata.security.TableControlRowPolicyStore(
                metadataBootstrap.catalogRegistry().tableGovernance(),
                connectorPolicies());
        masks = new org.pangrova.metadata.security.TableControlColumnMaskStore(
                metadataBootstrap.catalogRegistry().tableGovernance(),
                connectorPolicies());
        replacePolicies(minimum, mask);
        configureFeatureSecurity(new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(policies), new ColumnMaskingProcessor(masks)));
    }

    private void replacePolicies(int minimum, String mask) {
        policies.getPolicies(CATALOG, sourceSchema, "customers").forEach(policy -> policies.deletePolicy(policy.policyId()));
        masks.getColumnMasks(CATALOG, sourceSchema, "customers", "secret").forEach(value -> masks.deleteMask(value.maskId()));
        policies.savePolicy(new RowPolicy(0, "feature_rows", CATALOG, sourceSchema, "customers",
                "customer_id >= " + minimum, List.of(role), true, 1, null));
        masks.saveColumnMask(new ColumnMask(0, "feature_secret", CATALOG, sourceSchema, "customers", "secret",
                mask, List.of(role), List.of(), true, null));
    }

    private LanceTableHandle table() {
        var session = authenticatedCatalogSession(CATALOG);
        return (LanceTableHandle) metadataBootstrap.catalogRegistry().getCatalog(CATALOG).getMetadata(session)
                .getTableHandle(session, new SchemaTableName(sourceSchema, "customers"));
    }

    private List<String> readPublished(TypedRow result, long snapshot) throws Exception {
        String job = result.getString("job_id");
        await().atMost(Duration.ofMinutes(2)).untilAsserted(() ->
                assertThat(fileAuthorityFixture().published(job)).isPresent());
        var publication = fileAuthorityFixture().published(job).orElseThrow();
        var manifest = publication.manifest();
        assertThat(manifest.tenantId()).isEqualTo(tenant);
        assertThat(manifest.jobId()).isEqualTo(job);
        assertThat(manifest.artifactId()).isEqualTo(result.getString("artifact_id"));
        assertThat(manifest.generation()).isEqualTo(result.getString("generation"));
        assertThat(manifest.sourceSnapshot()).isEqualTo(Long.toString(snapshot));
        assertThat(publication.reports()).isNotEmpty();
        List<GenerationOutput> outputs = publication.outputs();
        assertThat(outputs).hasSize(Math.toIntExact(manifest.objectCount()));
        assertThat(outputs).isNotEmpty();
        List<String> rows = new ArrayList<>();
        for (var output : outputs) {
            Path path = output.opaqueUri().startsWith("file:") ? Path.of(URI.create(output.opaqueUri())) : Path.of(output.opaqueUri());
            byte[] bytes = Files.readAllBytes(path);
            assertThat(bytes.length).isEqualTo(output.sizeBytes());
            assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes)).isEqualTo(output.checksumSha256());
            try (var allocator = new RootAllocator(); var input = Files.newInputStream(path);
                 var reader = new ArrowStreamReader(input, allocator)) {
                assertThat(reader.getVectorSchemaRoot().getSchema().getFields()).extracting(field -> field.getName())
                        .containsExactly("customer_id", "event_ts", "secret");
                while (reader.loadNextBatch()) {
                    var root = reader.getVectorSchemaRoot();
                    for (int row = 0; row < root.getRowCount(); row++) {
                        rows.add(root.getVector("customer_id").getObject(row) + ":" + root.getVector("secret").getObject(row));
                    }
                }
            }
        }
        assertThat(rows).hasSize(Math.toIntExact(manifest.rowCount()));
        assertThat(outputs.stream().mapToLong(GenerationOutput::sizeBytes).sum()).isEqualTo(manifest.totalBytes());
        return rows;
    }

    private static String definition(String source) {
        return "{\"entity_keys\":[\"customer_id\"],\"event_time\":\"event_ts\",\"source_table\":\"" + source
                + "\",\"source_query\":\"SELECT customer_id,event_ts,secret FROM " + source + "\","
                + "\"transform_version\":\"v1\",\"schema\":{\"customer_id\":\"BIGINT\",\"event_ts\":\"TIMESTAMP\",\"secret\":\"VARCHAR\"},"
                + "\"freshness_target_ms\":60000,\"lineage\":[\"" + source + "\"]}";
    }
}
