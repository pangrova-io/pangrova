package org.pangrova.coordinator.materialization;

import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.port.PlanningRequest;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual public planning over official JDBC Iceberg, Calcite and PostgreSQL metadata. */
class PublicFullRetainedPlanningIntegrationTest extends ContainerTestBase {
    private static final String CATALOG = "lake";
    private static final String TENANT = "fence-tenant";
    private static final String USER = "fence-owner";
    private static final Map<String, String> SESSION = Map.of("catalog", CATALOG, "schema", "raw");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "group_key", Types.StringType.get()),
            Types.NestedField.required(3, "amount", Types.LongType.get()));

    @TempDir Path warehouse;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void publicPlanningRetainsOnlyTheRequestedSupportedInterval(boolean partitioned) throws Exception {
        verify(MigratedPostgres.create(), warehouse, partitioned);
    }

    static void verify(DataSource db, Path warehouse, boolean partitioned) throws Exception {
        var properties = RetainedMaterializationCatalogFixture.properties(
                db, warehouse, MaterializationRuntimeQualification.FULL_RELEASE_ZERO);
        try (var sdk = RetainedMaterializationCatalogFixture.open(properties)) {
            RetainedMaterializationCatalogFixture.createNamespaces(sdk);
            var source = sdk.createTable(TableIdentifier.of("raw", "events"), SCHEMA,
                    partitioned ? org.apache.iceberg.PartitionSpec.builderFor(SCHEMA).identity("group_key").build()
                            : org.apache.iceberg.PartitionSpec.unpartitioned());
            source.newAppend().appendFile(AffectedKeyInsertReadFenceIntegrationTest.rawFile(source, 1, "a", 2))
                    .commit();
            var registry = new CatalogRegistry(new org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory()
                    .create(Optional.of(db)), new PostgresCatalogDeploymentRepository(db),
                    d -> new ConnectorCatalogHandle(d, new IcebergConnector(d.name(),
                            RetainedMaterializationCatalogFixture.open(properties))), null, null);
            var metadata = new CatalogMetadata(registry, null, null, null);
            registry.register(new org.pangrova.metadata.api.catalog.CatalogDescriptor(CATALOG,
                    org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "iceberg",
                    org.pangrova.metadata.api.enums.CatalogState.ACTIVE, properties, "", Set.of(TENANT)));
            var tenants = new JdbcTenantStore(db);
            tenants.createTenant(new Tenant(TENANT, TENANT, TenantStatus.ACTIVE, null,
                    List.of(), List.of(), null, Map.of(), Instant.EPOCH, USER));
            tenants.addUserToTenant(TENANT, USER, TenantRole.MEMBER);
            try {
                var initial = observe(db, sdk, registry, metadata, source.currentSnapshot().snapshotId(),
                        Optional.empty(), partitioned);
                source.refresh();
                source.newAppend().appendFile(AffectedKeyInsertReadFenceIntegrationTest.rawFile(source, 2, "b", 3))
                        .commit();
                source.refresh();
                var refreshed = observe(db, sdk, registry, metadata, source.currentSnapshot().snapshotId(),
                        Optional.of(initial), partitioned);
                assertThat(refreshed.snapshotOf(AffectedKeyInsertReadFenceIntegrationTest.SOURCE).orElseThrow()
                        .snapshotToken()).isNotEqualTo(initial
                                .snapshotOf(AffectedKeyInsertReadFenceIntegrationTest.SOURCE).orElseThrow().snapshotToken());
            } finally {
                registry.shutdown();
            }
        }
    }

    private static SourceVector observe(DataSource db, org.apache.iceberg.BaseMetastoreCatalog sdk,
            CatalogRegistry registry, CatalogMetadata metadata, long snapshot, Optional<SourceVector> original,
            boolean partitioned) {
        var lifetime = new org.pangrova.coordinator.task.TestConnectorQuery(
                "public-original-full-" + UUID.randomUUID(), USER, TENANT, SESSION);
        metadata.beginQuery(lifetime.metadataSession());
        try {
            var actor = new QuerySession(lifetime.authority().queryId(), SESSION,
                    new UserIdentity(USER, Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                    new OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(lifetime.authority());
            var fixture = new AffectedKeyInsertReadFenceIntegrationTest.Fixture(db, sdk, registry, metadata, actor);
            if (original.isEmpty()) fixture.adopt("raw", "events");
            var access = fixture.authority(new PhysicalTableRef(CATALOG, InternalNamespace.SCHEMA_NAME,
                    InternalNamespace.candidateTableName(UUID.randomUUID().toString().replace("-", ""))));
            var planner = new CoordinatorMaterializationPlanner(fixture.compiler(actor), actor, registry,
                    new JdbcMaterializationCatalog(db), new TenantId(TENANT), access);
            var object = new MaterializationId(new TenantId(TENANT), QualifiedName.parse("lake.raw.cq"));
            var full = planner.plan(request(object, MaterializationKind.DYNAMIC_TABLE, RefreshMode.FULL));
            var provider = registry.getCatalog(CATALOG).getMaterializationSourceProvider().orElseThrow();
            var exact = full.sourceVector().snapshotOf(AffectedKeyInsertReadFenceIntegrationTest.SOURCE).orElseThrow();
            assertThat(provider.recognizesExactReadToken(exact)).isTrue();
            assertThat(full.supportedRefreshKinds()).containsExactly(RefreshKind.FULL);
            var incremental = planner.plan(request(object, MaterializationKind.DYNAMIC_TABLE, RefreshMode.INCREMENTAL));
            var ordinary = incremental.sourceVector().snapshotOf(AffectedKeyInsertReadFenceIntegrationTest.SOURCE)
                    .orElseThrow();
            assertThat(ordinary.snapshotToken()).isEqualTo(Long.toString(snapshot));
            assertThat(incremental.supportedRefreshKinds()).contains(RefreshKind.INCREMENTAL_APPEND_ONLY);
            var view = planner.plan(request(object, MaterializationKind.MATERIALIZED_VIEW, RefreshMode.FULL));
            assertThat(view.sourceVector().snapshotOf(AffectedKeyInsertReadFenceIntegrationTest.SOURCE)
                    .orElseThrow().snapshotToken()).isEqualTo(Long.toString(snapshot));
            original.ifPresent(previous -> {
                var requested = request(object, MaterializationKind.DYNAMIC_TABLE, RefreshMode.INCREMENTAL);
                for (var kind : List.of(RefreshKind.INCREMENTAL_APPEND_ONLY,
                        RefreshKind.INCREMENTAL_PARTITION_REPLACE)) {
                    var interval = new PlanningRequest.PublishedInterval(kind, previous);
                    var retained = planner.plan(new PlanningRequest(object, requested.kind(), requested.refreshMode(),
                            requested.definitionSql(), requested.definer(), requested.definerGroups(),
                            requested.definitionRevision(), requested.sessionProperties(), Optional.of(interval)));
                    var source = retained.sourceVector().snapshotOf(AffectedKeyInsertReadFenceIntegrationTest.SOURCE)
                            .orElseThrow();
                    assertThat(source.snapshotToken()).isEqualTo(exact.snapshotToken());
                    if (kind == RefreshKind.INCREMENTAL_PARTITION_REPLACE && !partitioned) {
                        assertThat(retained.supportedRefreshKinds()).containsExactly(RefreshKind.FULL);
                    } else {
                        assertThat(retained.supportedRefreshKinds()).containsExactlyInAnyOrder(RefreshKind.FULL, kind);
                    }
                }
            });
            return full.sourceVector();
        } finally {
            lifetime.seal();
            metadata.cleanupQuery(lifetime.authority());
            lifetime.retire();
        }
    }

    private static PlanningRequest request(MaterializationId object, MaterializationKind kind, RefreshMode mode) {
        return new PlanningRequest(object, kind, mode, "SELECT id, group_key FROM lake.raw.events",
                new Principal(USER), 1, SESSION);
    }
}
