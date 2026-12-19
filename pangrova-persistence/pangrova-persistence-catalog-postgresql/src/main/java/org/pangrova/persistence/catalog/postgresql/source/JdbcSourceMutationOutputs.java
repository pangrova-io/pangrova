package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceMutationOutput;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/** Bounded physical output transitions under the existing source mutation transaction. */
final class JdbcSourceMutationOutputs {
    private JdbcSourceMutationOutputs() {}

    static SourceMutationOutput.Recorded reserve(Connection c, SourceMutationOutput output) throws SQLException {
        return JdbcSourceOutputSlots.MUTATION.reserve(c, output);
    }

    static Optional<SourceMutationOutput.Recorded> read(Connection c, SourceMutationOutput output)
            throws SQLException {
        return JdbcSourceOutputSlots.MUTATION.read(c, output);
    }

    static void start(Connection c, SourceMutationOutput output) throws SQLException {
        JdbcSourceOutputSlots.MUTATION.start(c, output);
    }

    static void acknowledge(Connection c, SourceMutationOutput output, ExactObjectRevision revision)
            throws SQLException {
        JdbcSourceOutputSlots.MUTATION.acknowledge(c, output, revision);
    }

    static ExactObjectRevision acknowledged(Connection c, SourceMutationOutput output) throws SQLException {
        return JdbcSourceOutputSlots.MUTATION.acknowledged(c, output);
    }

    static ExactReceipt confirm(Connection c, SourceMutationOutput output, ExactObjectRevision revision, String digest)
            throws SQLException {
        return JdbcSourceOutputSlots.MUTATION.confirm(c, output, revision, digest);
    }

    static void requireVerified(Connection c, SourceMutationOutput output, ExactReceipt receipt) throws SQLException {
        JdbcSourceOutputSlots.MUTATION.requireVerified(c, output, receipt);
    }

}
