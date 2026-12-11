package org.pangrova.persistence.materialization.postgresql;

import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.BaseEvidence;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.PhysicalIdentity;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;

import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/** Reads receipts captured atomically by the original Native publication. Does not mutate or synthesize one. */
public final class JdbcNativeMaterializationCommits implements NativeMaterializationCommits {
    private final DataSource dataSource;

    public JdbcNativeMaterializationCommits(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public Optional<Capture> capture(String anchor) {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT tenant_id, catalog_name, table_name, commit_fingerprint, manifest_sha256, committed_at "
                        + "FROM materialization.native_commit_capture WHERE query_id=?")) {
            statement.setString(1, anchor);
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
                return Optional.of(new Capture(row.getString("tenant_id"), row.getString("catalog_name"),
                        row.getString("table_name"), row.getString("commit_fingerprint"),
                        HexFormat.of().formatHex(row.getBytes("manifest_sha256")),
                        row.getObject("committed_at", OffsetDateTime.class).toInstant()));
            }
        } catch (SQLException failure) {
            throw MaterializationException.repositoryFailure("native commit capture lookup failed", failure);
        }
    }

    @Override
    public Optional<BaseEvidence> publishedBase(Generation base) {
        // Same original-generation joins used by durable plan admission. A visible table or an
        // unqualified legacy commit alone cannot identify the originally allocated physical base.
        String query = """
                SELECT c.published_version, p.output_catalog_sha256, p.output_table_uuid,
                       p.output_location, p.output_schema_sha256
                FROM materialization.generations g
                JOIN materialization.objects o ON o.tenant_id=g.tenant_id AND o.object_name=g.object_name
                    AND o.published_generation_id=g.generation_id
                JOIN materialization.attempt_plan_admissions p ON p.attempt_id=g.producing_attempt_id
                JOIN materialization.native_commit_capture c ON c.query_id=p.execution_anchor
                    AND c.plan_admission_id=p.attempt_id AND c.tenant_id=g.tenant_id
                    AND c.catalog_name=g.physical_catalog
                    AND c.table_name=(g.physical_schema || '.' || g.physical_table)
                JOIN materialization.commit_evidence e ON e.attempt_id=p.attempt_id
                    AND e.commit_fingerprint=c.commit_fingerprint AND e.manifest_hash=encode(c.manifest_sha256,'hex')
                WHERE g.generation_id=? AND g.producing_attempt_id=? AND g.incarnation_id=? AND g.tenant_id=?
                    AND g.definition_revision=? AND g.state='PUBLISHED'
                    AND g.physical_catalog=? AND g.physical_schema=? AND g.physical_table=? AND g.object_name=?
                """;
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(query)) {
            statement.setObject(1, base.id().value());
            statement.setObject(2, base.producingAttempt().value());
            statement.setObject(3, base.incarnation().value());
            statement.setString(4, base.object().tenant().value());
            statement.setLong(5, base.definitionRevision());
            statement.setString(6, base.physicalTable().catalog());
            statement.setString(7, base.physicalTable().schema());
            statement.setString(8, base.physicalTable().table());
            statement.setString(9, base.object().name().toString());
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
                return Optional.of(new BaseEvidence(row.getLong("published_version"), new PhysicalIdentity(
                        row.getString("output_catalog_sha256"),
                        row.getObject("output_table_uuid", java.util.UUID.class),
                        row.getString("output_location"), row.getString("output_schema_sha256"))));
            }
        } catch (SQLException failure) {
            throw MaterializationException.repositoryFailure("original materialization base lookup failed", failure);
        }
    }

    @Override
    public Optional<BaseEvidence> pinnedPublication(PublishedMaterialization publication, ReaderId reader,
            String owner) {
        if (reader.kind() != org.pangrova.materialization.api.enums.ReaderKind.QUERY) {
            throw new IllegalArgumentException("Original output lookup requires its query reader");
        }
        String query = """
                SELECT p.attempt_id, c.published_version, p.output_catalog_sha256, p.output_table_uuid,
                       p.output_location, p.output_schema_sha256, e.attempt_id AS verified_evidence
                FROM materialization.generations g
                JOIN materialization.reader_pins r ON r.generation_id=g.generation_id
                JOIN execution_anchor q ON q.execution_id=r.reader_id
                LEFT JOIN materialization.attempt_plan_admissions p ON p.attempt_id=g.producing_attempt_id
                LEFT JOIN materialization.native_commit_capture c ON c.query_id=p.execution_anchor
                    AND c.plan_admission_id=p.attempt_id AND c.tenant_id=g.tenant_id
                    AND c.catalog_name=g.physical_catalog
                    AND c.table_name=(g.physical_schema || '.' || g.physical_table)
                LEFT JOIN materialization.commit_evidence e ON e.attempt_id=p.attempt_id
                    AND e.commit_fingerprint=c.commit_fingerprint AND e.manifest_hash=encode(c.manifest_sha256,'hex')
                WHERE g.generation_id=? AND g.tenant_id=? AND g.object_name=? AND g.definition_revision=?
                    AND g.physical_catalog=? AND g.physical_schema=? AND g.physical_table=?
                    AND g.state IN ('PUBLISHED','RETIRED') AND r.reader_kind='QUERY'
                    AND r.reader_id=? AND r.owner=? AND r.expires_at>clock_timestamp()
                    AND q.expires_at>clock_timestamp() AND q.recovery_drain_state=0
                """;
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(query)) {
            statement.setObject(1, publication.generation().value());
            statement.setString(2, publication.object().tenant().value());
            statement.setString(3, publication.object().name().toString());
            statement.setLong(4, publication.definitionRevision());
            var table = publication.physicalTable();
            statement.setString(5, table.catalog());
            statement.setString(6, table.schema());
            statement.setString(7, table.table());
            statement.setString(8, reader.id());
            statement.setString(9, owner);
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    throw MaterializationException.fenceRejected("Original published generation reader is not held");
                }
                if (row.getObject("attempt_id") == null) return Optional.empty();
                if (row.getObject("verified_evidence") == null) {
                    throw MaterializationException.evidenceMismatch("Original admitted output lacks commit evidence");
                }
                return Optional.of(new BaseEvidence(row.getLong("published_version"), new PhysicalIdentity(
                        row.getString("output_catalog_sha256"),
                        row.getObject("output_table_uuid", java.util.UUID.class),
                        row.getString("output_location"), row.getString("output_schema_sha256"))));
            }
        } catch (SQLException failure) {
            throw MaterializationException.repositoryFailure("original pinned publication lookup failed", failure);
        }
    }

    @Override
    public Optional<String> journalState(String anchor) {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT state FROM write_commit_journal WHERE query_id=?")) {
            statement.setString(1, anchor);
            try (var row = statement.executeQuery()) {
                return row.next() ? Optional.of(row.getString("state")) : Optional.empty();
            }
        } catch (SQLException failure) {
            throw MaterializationException.repositoryFailure("write journal lookup failed", failure);
        }
    }
}
