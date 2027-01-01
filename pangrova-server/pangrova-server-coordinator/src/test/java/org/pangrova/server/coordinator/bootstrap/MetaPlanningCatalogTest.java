package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.protocol.catalog.MaterializationTaskContract;

import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaPlanningCatalogTest {
    private final Owner owner = new Owner();
    private final CatalogMetadataAuthority unavailable = (tenant, principal) -> {
        assertThat(tenant).isEqualTo("tenant-a");
        assertThat(principal).isEqualTo("lake-owner");
        assertThat(owner.permits).isOne();
        throw new CatalogBackendException("ACL unavailable");
    };
    private final MetaPlanningCatalog.Read unexpected = (session, table, snapshot, catalog, access) -> {
        throw new AssertionError("No table may be read before ACL admission");
    };

    @Test
    void requiresSessionButDoesNotTouchCatalogForTableFreeQueries() {
        var compiler = new SqlCompilerFactory(null)
                .buildSqlCompiler(unavailable, new MetaCatalogDeploymentProjection(), unexpected);
        assertThatThrownBy(() -> compiler.compileToResult("SELECT 1")).hasMessageContaining("forSession");
        var bound = compiler.forSession(session(properties(), Optional.of(owner)));
        assertThat(bound.compileForPolicyApplication("SELECT 1").plan()).isNotNull();
        assertThat(owner.operations).isZero();
    }

    @Test
    void rejectsMissingOwnerTenantWrongQueryAndClosedOwnerBeforeAclRead() {
        assertThatThrownBy(() -> catalog(session(properties(), Optional.empty())).hasCatalog("lake"))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> catalog(session(Map.of("queryId", "q"), Optional.of(owner))).hasCatalog("lake"))
                .isInstanceOf(AccessDeniedException.class);
        var wrong = Map.of("tenant_id", "tenant-a", "queryId", "another");
        assertThatThrownBy(() -> catalog(session(wrong, Optional.of(owner))).hasCatalog("lake"))
                .isInstanceOf(AccessDeniedException.class);
        owner.closed = true;
        assertThatThrownBy(() -> catalog(session(properties(), Optional.of(owner))).hasCatalog("lake"))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(owner.operations).isZero();
    }

    @Test
    void releasesOriginalQueryPermitWhenAclReadFailsWithoutFallback() {
        var current = catalog(session(properties(), Optional.of(owner)));
        assertThatThrownBy(() -> current.hasCatalog("lake")).isInstanceOf(CatalogBackendException.class)
                .hasMessage("ACL unavailable");
        assertThat(owner.operations).isOne();
        assertThat(owner.permits).isZero();
    }

    @Test
    void aMatchingNameAndQueryIdCannotExposeAnUnleasedRefreshTarget() {
        var planning = catalog(session(properties(), Optional.of(owner)));
        var name = new QualifiedTableName("lake", InternalNamespace.SCHEMA_NAME,
                MaterializationTaskContract.candidate(owner.queryId()));
        assertThat(planning.hasSchema(name.catalog(), name.schema())).isFalse();
        assertThat(planning.tables(name.catalog(), name.schema())).isEmpty();
        assertThat(planning.unpublishedInsert(name)).isEmpty();
        assertThat(owner.operations).isZero();
    }

    @Test
    void verifiedHandlesCannotBecomeAnAlternateStatementWriter() {
        var projection = new MetaCatalogDeploymentProjection();
        var other = new MetaCatalogDeploymentProjection();
        var stores = org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores();
        var metadata = org.pangrova.coordinator.metadata.MetadataBootstrap.verified(projection,
                descriptor -> { throw new AssertionError("No unverified descriptor may open a connector"); },
                stores.maintenance(), Optional.empty(), new org.pangrova.metadata.cache.TieredMetadataCache());
        try {
            var compiler = new SqlCompilerFactory(metadata);
            assertThat(compiler.buildSqlCompiler(unavailable, projection, unexpected)).isNotNull();
            assertThat(QueryExecutionBootstrap.statementCatalog(metadata, projection)).isNull();
            assertThatThrownBy(() -> compiler.buildSqlCompiler(unavailable, other, unexpected))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> QueryExecutionBootstrap.statementCatalog(metadata, other))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> org.pangrova.coordinator.metadata.TestMetadataBootstrap.metadataService(metadata))
                    .isInstanceOf(IllegalArgumentException.class);
        } finally {
            metadata.shutdown();
        }
    }

    private MetaPlanningCatalog catalog(ConnectorSession session) {
        return new MetaPlanningCatalog(session, unavailable, new MetaCatalogDeploymentProjection(), unexpected);
    }

    private static Map<String, String> properties() {
        return Map.of("tenant_id", "tenant-a", "queryId", "q");
    }

    private static ConnectorSession session(Map<String, String> properties, Optional<ConnectorQueryAuthority> owner) {
        return new ConnectorSession() {
            @Override public String getUser() { return "lake-owner"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("sales"); }
            @Override public Map<String, String> getProperties() { return properties; }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return owner; }
        };
    }

    private static final class Owner implements ConnectorQueryAuthority {
        private int operations;
        private int permits;
        private boolean closed;

        @Override public String queryId() { return "q"; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() { throw new AssertionError(); }

        @Override
        public ConnectorQueryOperation enterOperation() {
            operations++;
            permits++;
            return () -> permits--;
        }
    }
}
