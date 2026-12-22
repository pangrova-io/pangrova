package org.pangrova.persistence.indexing.postgresql.metadata;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcScalarSourceOwnerMigrationTest {
    private static final String OLD_SCALAR_WRITER = "pangrova-scalar-selected-source-v3";

    @Test
    void upgradesPriorScalarAndNativeWithoutInventingOwnerWitnesses() throws SQLException {
        DataSource database = SharedPostgresContainer.isolatedDataSource("scalar_owner_migration");
        Flyway.configure().dataSource(database).locations("classpath:db/migration")
                .target("223").load().migrate();
        var store = new JdbcIndexMetadataStore(database, TableWriteAuthorityFixture.create()::requireCurrent);
        seed(store, database, "old-scalar", IndexType.BTREE, OLD_SCALAR_WRITER);
        seed(store, database, "old-native", IndexType.VECTOR, "old-native-writer");

        var migration = Flyway.configure().dataSource(database).locations("classpath:db/migration")
                .target("224").load();
        assertThat(migration.migrate().migrationsExecuted).isOne();
        assertThat(migration.migrate().migrationsExecuted).isZero();
        var oldScalar = store.findActiveIndexGeneration("old-scalar").orElseThrow();
        var oldNative = store.findActiveIndexGeneration("old-native").orElseThrow();
        assertThat(oldScalar.scalarSourceAuthority()).isEmpty();
        assertThat(oldNative.scalarSourceAuthority()).isEmpty();
        assertThat(oldScalar.format().writerBuildId()).isEqualTo(OLD_SCALAR_WRITER);
        assertThat(oldNative.format().writerBuildId()).isEqualTo("old-native-writer");
        assertThat(store.findPublishedIndexCandidates("tenant", "cat", "db", "items",
                "1", List.of("value"))).extracting(candidate -> candidate.descriptor().indexId())
                .doesNotContain("old-scalar");
        // A writer marker alone must never relabel an old proof.
        try (var connection = database.getConnection(); var update = connection.prepareStatement(
                "UPDATE index_generation_manifests SET writer_build_id=? WHERE index_id='old-scalar'")) {
            update.setString(1, IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
            assertThatThrownBy(update::executeUpdate).isInstanceOf(SQLException.class)
                    .satisfies(failure -> assertThat(((SQLException) failure).getSQLState()).isEqualTo("23514"));
        }
        assertThat(store.findActiveIndexGeneration("old-scalar")).contains(oldScalar);
    }

    private static void seed(JdbcIndexMetadataStore store, DataSource database,
            String id, IndexType type, String writer) throws SQLException {
        Instant now = Instant.EPOCH;
        store.registerIndex(new IndexDescriptor(id, id, "cat", "db", "items", List.of("value"),
                type, Map.of(), IndexState.READY, null, 0, "1", "1", now, now, "tenant"));
        var format = IndexGenerationFormat.currentScalar();
        try (var connection = database.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO index_generation_manifests
                (index_id,generation,source_id,source_snapshot,artifact_type,format_id,format_major,format_minor,
                 schema_sha256,writer_build_id,object_count,row_count,total_bytes,manifest_sha256,
                 publication_epoch,state,published_at)
                VALUES (?,0,?,'1',?,?,?,?,?,?,0,0,0,?,1,'ACTIVE',CURRENT_TIMESTAMP)
                """)) {
            insert.setString(1, id);
            insert.setString(2, type == IndexType.VECTOR ? "cat.db.items" : "old-selected");
            insert.setString(3, type == IndexType.VECTOR ? "VECTOR_INDEX" : type.name());
            insert.setString(4, format.formatId());
            insert.setInt(5, format.majorVersion());
            insert.setInt(6, format.minorVersion());
            insert.setString(7, format.schemaSha256());
            insert.setString(8, writer);
            insert.setString(9, "b".repeat(64));
            assertThat(insert.executeUpdate()).isOne();
        }
    }
}
