package org.pangrova.coordinator.materialization;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.persistence.materialization.api.publication.MaterializationCatalog;
import org.pangrova.persistence.materialization.api.publication.MaterializationPublicationSnapshot;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.planner.mv.MaterializedViewRewriteCatalog;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;

class KernelMaterializedViewRewriteCatalogTest {

    private final java.util.ArrayList<PublishedMaterialization> pins = new java.util.ArrayList<>();

    private static final String TENANT = "tenant-a";
    private static final Instant NOW = Instant.parse("2026-10-23T00:00:00Z");
    private static final SourceRef ORDERS = new SourceRef("iceberg", "lake", "db", "orders");

    @Test
    void exposesPublishedViewWithItsPublishedGeneration() {
        var catalog = new FakeCatalog(List.of(materializedView("lake.db.orders_mv", NOW)));
        var rewrite = create(catalog, session("alice", Map.of()));

        assertThat(rewrite).isPresent();
        var views = rewrite.orElseThrow().candidates(Set.of("lake.db.orders"));
        assertThat(pins).containsExactly(catalog.listPublished(new TenantId(TENANT)).get(0));
        assertThat(views).singleElement().satisfies(view -> {
            assertThat(view.qualifiedName()).isEqualTo("lake.db.orders_mv");
            assertThat(view.definitionSql()).isEqualTo("SELECT id, SUM(amount) AS total FROM orders GROUP BY id");
            assertThat(view.physicalSchema()).isEqualTo("__pangrova_materializations");
            assertThat(view.maxStaleness()).isEqualTo(Duration.ofMinutes(30));
        });
    }

    @Test
    void freshlyPublishedSuspendedViewIsReadableButNeverOfferedToRewrite() {
        var view = materialization("lake.db.orders_mv", NOW,
                MaterializationKind.MATERIALIZED_VIEW, ObjectState.SUSPENDED);
        var catalog = new FakeCatalog(List.of(view));
        assertThat(catalog.findPublished(view.object())).contains(view);
        var rewrite = create(catalog, session("alice", Map.of())).orElseThrow();
        assertThat(rewrite.candidates(Set.of("lake.db.orders"))).isEmpty();
        assertThat(pins).isEmpty();
    }

    @Test
    void rewriteIsDisabledBySessionProperty() {
        var catalog = new FakeCatalog(List.of(materializedView("lake.db.orders_mv", NOW)));

        assertThat(create(catalog, session("alice", Map.of(
                KernelMaterializedViewRewriteCatalog.ENABLED_PROPERTY, "off")))).isEmpty();
    }

    @Test
    void invalidStalenessDisablesRewriteInsteadOfExposingEverything() {
        var catalog = new FakeCatalog(List.of(materializedView("lake.db.orders_mv", NOW)));

        assertThat(create(catalog, session("alice", Map.of(
                KernelMaterializedViewRewriteCatalog.MAX_STALENESS_PROPERTY, "soon")))).isEmpty();
        assertThat(create(catalog, session("alice", Map.of(
                KernelMaterializedViewRewriteCatalog.MAX_STALENESS_PROPERTY, "0")))).isEmpty();
    }

    @Test
    void dynamicTablesAreNeverRewriteCandidates() {
        var dynamicTable = materialization("lake.db.orders_dt", NOW,
                MaterializationKind.DYNAMIC_TABLE, ObjectState.ACTIVE);
        var catalog = new FakeCatalog(List.of(dynamicTable));

        var rewrite = create(catalog, session("alice", Map.of()));

        assertThat(rewrite).isPresent();
        assertThat(rewrite.orElseThrow().candidates(Set.of("lake.db.orders"))).isEmpty();
    }

    @Test
    void staleGenerationIsNotOffered() {
        var catalog = new FakeCatalog(List.of(
                materializedView("lake.db.orders_mv", NOW.minus(Duration.ofHours(2)))));
        var rewrite = create(catalog, session("alice", Map.of())).orElseThrow();

        assertThat(rewrite.candidates(Set.of("lake.db.orders"))).isEmpty();
    }

    @Test
    void viewsInAnotherSchemaAreNotOffered() {
        var catalog = new FakeCatalog(List.of(materializedView("lake.other.orders_mv", NOW)));
        var rewrite = create(catalog, session("alice", Map.of())).orElseThrow();

        assertThat(rewrite.candidates(Set.of("lake.db.orders"))).isEmpty();
    }

    @Test
    void deniedMetadataReadHidesTheView() {
        var catalog = new FakeCatalog(List.of(materializedView("lake.db.orders_mv", NOW)));
        var rewrite = create(catalog, session("alice", Map.of()), denyMetadata()).orElseThrow();

        assertThat(rewrite.candidates(Set.of("lake.db.orders"))).isEmpty();
    }

    @Test
    void anonymousSessionCannotRewrite() {
        var catalog = new FakeCatalog(List.of(materializedView("lake.db.orders_mv", NOW)));

        assertThat(create(catalog, session("anonymous", Map.of()))).isEmpty();
    }

    @Test
    void exposedCandidateGenerationIsReaderPinned() {
        PublishedMaterialization view = materializedView("lake.db.orders_mv", NOW);
        var pinned = new java.util.ArrayList<GenerationId>();
        var rewrite = KernelMaterializedViewRewriteCatalog.create(
                new PlanningMaterializations(new FakeCatalog(List.of(view)), TENANT, OptionalLong.empty()),
                session("alice", Map.of()),
                allowAll(), NOW, published -> pinned.add(published.generation())).orElseThrow();

        assertThat(rewrite.candidates(Set.of("lake.db.orders"))).hasSize(1);
        assertThat(pinned).containsExactly(view.generation());
    }

    @Test
    void candidateWhoseGenerationCannotBePinnedIsNotOffered() {
        var rewrite = KernelMaterializedViewRewriteCatalog.create(
                new PlanningMaterializations(new FakeCatalog(List.of(materializedView("lake.db.orders_mv", NOW))),
                        TENANT, OptionalLong.empty()),
                session("alice", Map.of()), allowAll(), NOW, published -> {
                    throw new IllegalStateException("generation is no longer readable");
                }).orElseThrow();

        assertThat(rewrite.candidates(Set.of("lake.db.orders"))).isEmpty();
    }

    private Optional<MaterializedViewRewriteCatalog> create(MaterializationCatalog catalog,
            ConnectorSession session) {
        return create(catalog, session, allowAll());
    }

    private Optional<MaterializedViewRewriteCatalog> create(MaterializationCatalog catalog,
            ConnectorSession session, AccessControl accessControl) {
        return KernelMaterializedViewRewriteCatalog.create(
                new PlanningMaterializations(catalog, TENANT, OptionalLong.empty()), session,
                accessControl, NOW, pins::add);
    }

    private static ConnectorSession session(String user, Map<String, String> properties) {
        return new ConnectorSession() {
            @Override
            public String getUser() {
                return user;
            }

            @Override
            public Optional<String> getCatalog() {
                return Optional.of("lake");
            }

            @Override
            public Optional<String> getSchema() {
                return Optional.of("db");
            }

            @Override
            public Map<String, String> getProperties() {
                return properties;
            }

            @Override
            public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.empty();
            }
        };
    }

    private static PublishedMaterialization materializedView(String name, Instant publishedAt) {
        return materialization(name, publishedAt, MaterializationKind.MATERIALIZED_VIEW, ObjectState.ACTIVE);
    }

    private static PublishedMaterialization materialization(String name, Instant publishedAt,
            MaterializationKind kind, ObjectState state) {
        MaterializationId object = new MaterializationId(new TenantId(TENANT),
                QualifiedName.parse(name));
        return new PublishedMaterialization(object, kind, state, new GenerationId(UUID.randomUUID()),
                new PhysicalTableRef("lake", "__pangrova_materializations",
                        "__pangrova_mat_" + "a".repeat(32)),
                1, "SELECT id, SUM(amount) AS total FROM orders GROUP BY id",
                new OutputSchema(List.of(
                        new ColumnDefinition("id", "BIGINT", false, 0),
                        new ColumnDefinition("total", "BIGINT", true, 1))),
                Set.of(ORDERS), RefreshKind.FULL,
                new SourceVector(Map.of(), 1), publishedAt);
    }

    private static AccessControl allowAll() {
        return accessControl(false);
    }

    private static AccessControl denyMetadata() {
        return accessControl(true);
    }

    private static AccessControl accessControl(boolean deny) {
        return (AccessControl) Proxy.newProxyInstance(AccessControl.class.getClassLoader(),
                new Class<?>[] {AccessControl.class}, (proxy, method, args) -> {
                    if (deny && method.getName().equals("checkCanReadTableMetadata")) {
                        throw new AccessDeniedException("denied by test policy");
                    }
                    return method.getReturnType() == boolean.class ? false : null;
                });
    }

    private static final class FakeCatalog implements MaterializationCatalog {

        private final List<PublishedMaterialization> published;

        private FakeCatalog(List<PublishedMaterialization> published) {
            this.published = published;
        }

        @Override
        public Optional<PublishedMaterialization> findPublished(MaterializationId object) {
            return published.stream()
                    .filter(candidate -> candidate.object().equals(object))
                    .findFirst();
        }

        @Override
        public List<PublishedMaterialization> listPublished(TenantId tenant) {
            return published.stream()
                    .filter(candidate -> candidate.object().tenant().equals(tenant))
                    .toList();
        }

        @Override
        public MaterializationPublicationSnapshot snapshot(TenantId tenant, OptionalLong admissionRevision) {
            return new MaterializationPublicationSnapshot(tenant, registryEpoch(tenant), listPublished(tenant));
        }

        @Override
        public long registryEpoch(TenantId tenant) {
            return 1;
        }
    }
}
