package org.pangrova.testing.integration.catalog;

import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.server.coordinator.bootstrap.PaimonAuthoritativeCatalogFactory;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlState;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Same-transaction real authorization, seed rollback and concurrent existing-name tests. */
final class PaimonInitialRegistrationTests {
    private PaimonInitialRegistrationTests() {}

    static PaimonAuthoritativeCatalogFactory.Created verify(DataSource db,
            PaimonAuthoritativeCatalogFactory.Catalog catalog, String sql) throws Exception {
        assertThatThrownBy(() -> PaimonInitialRegistrationFixture.create(db, catalog, "other", sql))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> PaimonInitialRegistrationFixture.create(db, catalog, "tenant", sql))
                .isInstanceOf(AuthorizationDeniedException.class);
        verifyAbsent(db);
        PaimonInitialRegistrationFixture.grantCreate(db);
        try (var unreserved = new PaimonInitialRegistrationFixture(db, "tenant", sql, false)) {
            assertThatThrownBy(() -> catalog.create(unreserved.context()))
                    .hasMessageContaining("Coordinator statement reservation");
        }
        try (var revoked = new PaimonInitialRegistrationFixture(db, "tenant", sql, true)) {
            assertThat(new JdbcGrantStore(db).revokeGrants("writer", Privilege.CREATE_TABLE,
                    "lake", "db", "docs")).isPositive();
            assertThatThrownBy(() -> catalog.create(revoked.context()))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
        PaimonInitialRegistrationFixture.grantCreate(db);
        assertThatThrownBy(() -> PaimonInitialRegistrationFixture.create(db, catalog, "tenant",
                sql.replace("'parquet'", "'orc'"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PaimonInitialRegistrationFixture.create(db, catalog, "tenant",
                sql.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PaimonInitialRegistrationFixture.create(db, catalog, "tenant", "SELECT 1"))
                .isInstanceOf(IllegalArgumentException.class);
        try (var changed = new PaimonInitialRegistrationFixture(db, "tenant", sql, true)) {
            changed.observeDifferentSql(sql.replace("region VARCHAR", "region BIGINT"));
            assertThatThrownBy(() -> catalog.create(changed.context()))
                    .hasMessageContaining("original admitted live statement subject");
        }
        verifyAbsent(db);
        verifyRegistrationRollback(db, catalog, sql);
        var created = compete(db, catalog, sql);
        var store = new PostgresTableStoreFactory().create(Optional.of(db)).control();
        var registration = store.find("lake", "db", "docs").orElseThrow();
        assertThat(registration.ownerPrincipal()).isEqualTo("alice");
        assertThat(registration.ownershipMode()).isEqualTo(OwnershipMode.MANAGED);
        assertThat(registration.state()).isEqualTo(TableControlState.ACTIVE);
        assertThat(registration.metadataRevision()).isOne();
        assertThat(registration.catalogIncarnationId()).isEqualTo(created.root().deployment().incarnation());
        assertThat(registration.catalogRevision()).isEqualTo(created.root().deployment().revision());
        assertThat(registration.format()).isEqualTo("PAIMON");
        assertThat(registration.formatTableUuid()).isEqualTo(created.root().tableUuid().toString());
        assertThat(registration.formatLocation()).isEqualTo(created.root().scope().tableRoot());
        assertThat(counts(db)).containsExactly(1L, 1L, 1L, 1L, 1L);
        assertThatThrownBy(() -> PaimonInitialRegistrationFixture.create(db, catalog, "tenant", sql))
                .hasMessageContaining("already has an authoritative root");
        assertThat(store.find("lake", "db", "docs")).contains(registration);
        assertThat(counts(db)).containsExactly(1L, 1L, 1L, 1L, 1L);
        return created;
    }

    private static void verifyRegistrationRollback(DataSource db, PaimonAuthoritativeCatalogFactory.Catalog catalog,
            String sql) throws Exception {
        sql(db, "CREATE FUNCTION reject_initial_registration() RETURNS trigger LANGUAGE plpgsql AS $$ "
                + "BEGIN RAISE EXCEPTION 'fixture registration rejection'; END; $$");
        sql(db, "CREATE TRIGGER reject_initial_registration BEFORE INSERT ON table_control_registry "
                + "FOR EACH ROW EXECUTE FUNCTION reject_initial_registration()");
        try {
            assertThatThrownBy(() -> PaimonInitialRegistrationFixture.create(db, catalog, "tenant", sql))
                    .hasStackTraceContaining("fixture registration rejection");
            verifyAbsent(db);
        } finally {
            sql(db, "DROP TRIGGER reject_initial_registration ON table_control_registry");
            sql(db, "DROP FUNCTION reject_initial_registration()");
        }
    }

    private static PaimonAuthoritativeCatalogFactory.Created compete(DataSource db,
            PaimonAuthoritativeCatalogFactory.Catalog catalog, String sql) throws Exception {
        var barrier = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> race(db, catalog, sql, barrier));
            var second = pool.submit(() -> race(db, catalog, sql, barrier));
            var a = first.get(20, TimeUnit.SECONDS);
            var b = second.get(20, TimeUnit.SECONDS);
            assertThat(a.isPresent()).isNotEqualTo(b.isPresent());
            return a.orElseGet(b::orElseThrow);
        } finally {
            pool.shutdownNow();
        }
    }

    private static Optional<PaimonAuthoritativeCatalogFactory.Created> race(DataSource db,
            PaimonAuthoritativeCatalogFactory.Catalog catalog, String sql,
            CyclicBarrier barrier) throws Exception {
        try (var statement = new PaimonInitialRegistrationFixture(db, "tenant", sql, true)) {
            barrier.await(10, TimeUnit.SECONDS);
            try {
                return Optional.of(catalog.create(statement.context()));
            } catch (IllegalStateException rejected) {
                assertThat(rejected).hasMessageContaining("already has an authoritative root");
                return Optional.empty();
            }
        }
    }

    private static void verifyAbsent(DataSource db) throws Exception {
        assertThat(counts(db)).containsExactly(0L, 0L, 0L, 0L, 0L);
    }

    private static List<Long> counts(DataSource db) throws SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT (SELECT count(*) FROM paimon_catalog_heads),
                       (SELECT count(*) FROM paimon_catalog_initial_schemas),
                       (SELECT count(*) FROM table_control_registry),
                       (SELECT count(*) FROM table_control_name_reservation),
                       (SELECT count(*) FROM invalidation_log WHERE invalidation_type='TABLE')
                """); var row = query.executeQuery()) {
            assertThat(row.next()).isTrue();
            return List.of(row.getLong(1), row.getLong(2), row.getLong(3), row.getLong(4), row.getLong(5));
        }
    }

    private static void sql(DataSource db, String statement) throws SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(statement)) {
            query.executeUpdate();
        }
    }
}
