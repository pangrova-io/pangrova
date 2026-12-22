package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/** Bounded physical output transitions under the existing source mutation transaction. */
final class JdbcSourceOutputSlots {
    static final JdbcSourceOutputSlots MUTATION = new JdbcSourceOutputSlots("managed_source_mutation_outputs");
    static final JdbcSourceOutputSlots REALTIME = new JdbcSourceOutputSlots("managed_realtime_merge_outputs");
    private final String table;

    private JdbcSourceOutputSlots(String table) { this.table = table; }

    SourceMutationOutput.Recorded reserve(Connection c, SourceMutationOutput output) throws SQLException {
        var prior = read(c, output);
        if (prior.isPresent()) return prior.orElseThrow();
        try (var insert = c.prepareStatement("""
                INSERT INTO %s(fingerprint,kind,relative_path,provider,scope_sha256,
                    object_key,bytes,sha256) VALUES(?,?,?,?,?,?,?,?)
                """.formatted(table))) {
            insert.setString(1, output.fingerprint());
            insert.setString(2, output.kind().name());
            insert.setString(3, output.relativePath());
            insert.setString(4, output.target().provider().name());
            insert.setString(5, output.target().scopeSha256());
            insert.setString(6, output.target().objectKey());
            insert.setLong(7, output.target().sizeBytes());
            insert.setString(8, output.sha256());
            insert.executeUpdate();
        }
        return new SourceMutationOutput.Recorded(output, CatalogWriteObjectState.RESERVED, Optional.empty());
    }

    Optional<SourceMutationOutput.Recorded> read(Connection c, SourceMutationOutput output)
            throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT * FROM %s WHERE fingerprint=? AND kind=? FOR UPDATE
                """.formatted(table))) {
            query.setString(1, output.fingerprint());
            query.setString(2, output.kind().name());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var target = output.target();
                if (!output.relativePath().equals(row.getString("relative_path"))
                        || !target.provider().name().equals(row.getString("provider"))
                        || !target.scopeSha256().equals(row.getString("scope_sha256"))
                        || !target.objectKey().equals(row.getString("object_key"))
                        || target.sizeBytes() != row.getLong("bytes")
                        || !output.sha256().equals(row.getString("sha256"))) {
                    throw new IllegalStateException("Original mutation output differs from its retained reservation");
                }
                return Optional.of(new SourceMutationOutput.Recorded(output,
                        CatalogWriteObjectState.valueOf(row.getString("state")),
                        Optional.ofNullable(row.getString("version_id")).map(target::acknowledged)));
            }
        }
    }

    private SourceMutationOutput.Recorded require(Connection c, SourceMutationOutput output)
            throws SQLException {
        return read(c, output).orElseThrow(() -> new IllegalStateException("Original mutation output not reserved"));
    }

    void start(Connection c, SourceMutationOutput output) throws SQLException {
        if (require(c, output).state() != CatalogWriteObjectState.RESERVED) {
            throw new IllegalStateException("Original mutation output already started; no resubmission");
        }
        advance(c, output, CatalogWriteObjectState.STARTED, null);
    }

    void acknowledge(Connection c, SourceMutationOutput output, ExactObjectRevision revision)
            throws SQLException {
        output.verified(revision, output.sha256()); // Validate identity, not independent readback.
        var row = require(c, output);
        if (row.state() == CatalogWriteObjectState.STARTED) {
            advance(c, output, CatalogWriteObjectState.ACKNOWLEDGED, revision.versionId());
        } else if (!row.revision().orElseThrow().equals(revision)) {
            throw new IllegalStateException("Original mutation acknowledgement differs from retained provider version");
        }
    }

    ExactObjectRevision acknowledged(Connection c, SourceMutationOutput output) throws SQLException {
        return require(c, output).revision().orElseThrow(() ->
                new IllegalStateException("Original mutation PUT acknowledgement is unknown"));
    }

    ExactReceipt confirm(Connection c, SourceMutationOutput output, ExactObjectRevision revision, String digest)
            throws SQLException {
        var receipt = output.verified(revision, digest);
        var row = require(c, output);
        if (!row.revision().orElseThrow().equals(revision)) {
            throw new IllegalStateException("Mutation readback differs from its original provider acknowledgement");
        }
        if (row.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
            advance(c, output, CatalogWriteObjectState.VERIFIED, revision.versionId());
        }
        return receipt;
    }

    void requireVerified(Connection c, SourceMutationOutput output, ExactReceipt receipt) throws SQLException {
        var retained = require(c, output);
        if (retained.state() != CatalogWriteObjectState.VERIFIED
                || !output.verified(retained.revision().orElseThrow(), output.sha256()).equals(receipt)) {
            throw new IllegalStateException("Schema candidate requires its actual original verified output");
        }
    }

    private void advance(Connection c, SourceMutationOutput output, CatalogWriteObjectState state,
            String version) throws SQLException {
        try (var statement = c.prepareStatement("""
                UPDATE %s SET state=?,version_id=? WHERE fingerprint=? AND kind=?
                """.formatted(table))) {
            statement.setString(1, state.name());
            statement.setString(2, version);
            statement.setString(3, output.fingerprint());
            statement.setString(4, output.kind().name());
            if (statement.executeUpdate() != 1) throw new IllegalStateException("Original mutation output lost");
        }
    }
}
