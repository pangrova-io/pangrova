package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;

import javax.sql.DataSource;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;

/** Historical metadata fixture only; the current product never publishes an unqualified writer. */
public final class ScalarHistoricalPublicationFixture {

    private ScalarHistoricalPublicationFixture() {}

    public static void makeHistorical(DataSource database, String indexId, String writer) {
        if (IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER.equals(writer)) {
            throw new IllegalArgumentException("Historical fixture requires a historical writer");
        }
        try (var connection = database.getConnection(); var update = connection.prepareStatement("""
                UPDATE index_generation_manifests SET writer_build_id=?,
                    scalar_source_owner_identity=NULL, scalar_source_authority_sha256=NULL
                WHERE index_id=? AND generation=0 AND state='ACTIVE'
                """)) {
            update.setString(1, writer);
            update.setString(2, indexId);
            assertThat(update.executeUpdate()).isOne();
        } catch (SQLException failure) {
            throw new AssertionError("Historical scalar fixture could not be persisted", failure);
        }
    }
}
