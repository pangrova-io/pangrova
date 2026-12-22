package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/** Immutable empty-table declaration, retained by the same catalog transaction as the exclusive root. */
final class JdbcPaimonInitialSchemas {
    private JdbcPaimonInitialSchemas() {}

    static void create(Connection c, Root root, UUID revision, PaimonInitialSchema seed) throws SQLException {
        try (var head = c.prepareStatement("""
                INSERT INTO paimon_catalog_heads(table_uuid,branch,catalog_name,catalog_incarnation,catalog_revision,
                    tenant_id,schema_name,table_name,storage_namespace,table_root,schema_id,schema_fingerprint,
                    reference_revision) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                """); var schema = c.prepareStatement("""
                INSERT INTO paimon_catalog_initial_schemas(table_uuid,branch,schema_id,schema_fingerprint,
                    schema_uri,schema_wire,schema_sha256) VALUES(?,?,?,?,?,?,?)
                    """)) {
            int parameter = 1;
            head.setObject(parameter++, root.tableUuid());
            head.setString(parameter++, root.branch());
            head.setString(parameter++, root.deployment().catalog());
            head.setString(parameter++, root.deployment().incarnation());
            head.setLong(parameter++, root.deployment().revision());
            head.setString(parameter++, root.tenant());
            head.setString(parameter++, root.schema());
            head.setString(parameter++, root.table());
            head.setString(parameter++, root.scope().namespaceId());
            head.setString(parameter++, root.scope().tableRoot());
            head.setLong(parameter++, root.schemaId());
            head.setString(parameter++, root.schemaFingerprint());
            head.setObject(parameter, revision);
            head.executeUpdate();
            schema.setObject(1, root.tableUuid());
            schema.setString(2, root.branch());
            schema.setLong(3, root.schemaId());
            schema.setString(4, seed.fingerprint());
            schema.setString(5, seed.objectUri());
            schema.setBytes(6, seed.wire());
            schema.setBytes(7, HexFormat.of().parseHex(seed.sha256()));
            schema.executeUpdate();
        }
    }

    static void requireFreshName(Connection connection, Root root) throws SQLException {
        try (var read = connection.prepareStatement("""
                SELECT 1 FROM paimon_catalog_heads WHERE catalog_name=? AND catalog_incarnation=?
                  AND schema_name=? AND table_name=? AND branch='main' LIMIT 1
                """)) {
            read.setString(1, root.deployment().catalog());
            read.setString(2, root.deployment().incarnation());
            read.setString(3, root.schema());
            read.setString(4, root.table());
            try (var rows = read.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("Paimon table name already has an authoritative root");
            }
        }
    }

    record Head(Root root, UUID revision, long snapshot, PaimonInitialSchema seed) {}

    static Head head(Connection c, SourceCatalogDeployment deployment, String tenant, UUID table,
            boolean writeLock) throws SQLException {
        // Both statements are fixed catalog operations; no caller supplies SQL or a lock suffix.
        String sql = writeLock ? """
                SELECT * FROM paimon_catalog_heads WHERE table_uuid=? AND branch='main'
                  AND catalog_name=? AND catalog_incarnation=? AND catalog_revision=? AND tenant_id=? FOR UPDATE
                """ : """
                SELECT * FROM paimon_catalog_heads WHERE table_uuid=? AND branch='main'
                  AND catalog_name=? AND catalog_incarnation=? AND catalog_revision=? AND tenant_id=? FOR SHARE
                """;
        try (var read = c.prepareStatement(sql)) {
            read.setObject(1, table);
            read.setString(2, deployment.catalog());
            read.setString(3, deployment.incarnation());
            read.setLong(4, deployment.revision());
            read.setString(5, tenant);
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("No exact authoritative Paimon head");
                var root = JdbcPaimonAcceptedRequests.root(row);
                return new Head(root, row.getObject("reference_revision", UUID.class),
                        row.getLong("snapshot_id"), require(c, root));
            }
        }
    }

    /** Logical name only establishes the one immutable physical root within this exact deployment. */
    static Head namedHead(Connection c, SourceCatalogDeployment deployment, String tenant, String schema, String table)
            throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT table_uuid FROM paimon_catalog_heads WHERE catalog_name=? AND catalog_incarnation=?
                  AND catalog_revision=? AND tenant_id=? AND schema_name=? AND table_name=? AND branch='main'
                FOR SHARE
                """)) {
            query.setString(1, deployment.catalog());
            query.setString(2, deployment.incarnation());
            query.setLong(3, deployment.revision());
            query.setString(4, tenant);
            query.setString(5, schema);
            query.setString(6, table);
            UUID id;
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("No exact authoritative Paimon table");
                id = rows.getObject("table_uuid", UUID.class);
                if (rows.next()) throw new IllegalStateException("Ambiguous authoritative Paimon table");
            }
            var selected = head(c, deployment, tenant, id, false);
            if (!selected.root().schema().equals(schema) || !selected.root().table().equals(table)) {
                throw new IllegalStateException("Paimon selected physical root differs from its exact name");
            }
            return selected;
        }
    }

    /** Resolve the immutable declaration from this publication's sealed ordinal, never the current head. */
    static PaimonInitialSchema acceptedSeed(Connection c, PaimonRetainedPublication publication)
            throws SQLException {
        var root = publication.root();
        try (var query = c.prepareStatement("""
                SELECT schema_uri,schema_wire,schema_sha256 FROM paimon_publication_schema_receipts
                WHERE fingerprint=? AND table_uuid=? AND branch=? AND selected_revision=? AND selected_snapshot=?
                  AND schema_id=? AND schema_fingerprint=? AND schema_member_ordinal<?
                """)) {
            query.setString(1, publication.fingerprint());
            query.setObject(2, root.tableUuid());
            query.setString(3, root.branch());
            query.setObject(4, publication.revision());
            query.setLong(5, publication.snapshot());
            query.setLong(6, root.schemaId());
            query.setString(7, root.schemaFingerprint());
            query.setLong(8, publication.memberCount());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Paimon accepted publication lacks its exact SDK declaration");
                }
                var seed = PaimonInitialSchema.restore(root.schemaFingerprint(), rows.getString("schema_uri"),
                        rows.getBytes("schema_wire"), HexFormat.of().formatHex(rows.getBytes("schema_sha256")));
                if (rows.next()) throw new IllegalStateException("Ambiguous Paimon publication schema membership");
                return seed;
            }
        }
    }

    static void requireAcceptedSeed(Connection c, PaimonRetainedPublication publication, PaimonInitialSchema seed)
            throws SQLException {
        if (!seed.equals(acceptedSeed(c, publication))) {
            throw new IllegalStateException("Paimon accepted publication lacks the exact immutable initial schema");
        }
    }

    static void advance(Connection c, Head parent, String executionId, String actor, PaimonInitialSchema next)
            throws SQLException {
        var root = parent.root();
        if (!next.objectUri().equals(root.scope().tableRoot() + "/schema/schema-1")) {
            throw new IllegalArgumentException("Paimon schema successor belongs to another object");
        }
        try (var insert = c.prepareStatement("""
                INSERT INTO paimon_unpublished_schema_additions
                    (table_uuid,branch,parent_revision,reference_revision,parent_fingerprint,schema_id,
                     schema_fingerprint,schema_uri,schema_wire,schema_sha256,execution_id,principal)
                VALUES(?,?,?,?,?,1,?,?,?,?,?,?)
                """)) {
            int parameter = 1;
            insert.setObject(parameter++, root.tableUuid());
            insert.setString(parameter++, root.branch());
            insert.setObject(parameter++, parent.revision());
            UUID revision = UUID.randomUUID();
            insert.setObject(parameter++, revision);
            insert.setString(parameter++, root.schemaFingerprint());
            insert.setString(parameter++, next.fingerprint());
            insert.setString(parameter++, next.objectUri());
            insert.setBytes(parameter++, next.wire());
            insert.setBytes(parameter++, HexFormat.of().parseHex(next.sha256()));
            insert.setString(parameter++, executionId);
            insert.setString(parameter, actor);
            if (insert.executeUpdate() != 1) throw new IllegalStateException("Paimon schema was not registered");
            var observed = head(c, root.deployment(), root.tenant(), root.tableUuid(), true);
            var expected = parent.snapshot() == 0 ? revision : parent.revision();
            if (observed.root().schemaId() != 1 || observed.snapshot() != parent.snapshot()
                    || !observed.revision().equals(expected)
                    || !observed.seed().equals(next)) {
                throw new IllegalStateException("Paimon schema registration lost its original statement");
            }
        }
    }

    static PaimonInitialSchema require(Connection c, Root root) throws SQLException {
        return selected(c, root.tableUuid(), root.branch()).filter(seed ->
                root.schemaFingerprint().equals(seed.fingerprint())).orElseThrow(
                        () -> new IllegalStateException("Paimon head has no exact authoritative initial schema"));
    }

    private static Optional<PaimonInitialSchema> selected(Connection c, UUID table, String branch)
            throws SQLException {
        try (var query = c.prepareStatement("SELECT schema_fingerprint,schema_uri,schema_wire,schema_sha256 "
                + "FROM paimon_authoritative_schema_heads WHERE table_uuid=? AND branch=?")) {
            query.setObject(1, table);
            query.setString(2, branch);
            try (var row = query.executeQuery()) {
                return row.next() ? Optional.of(PaimonInitialSchema.restore(row.getString("schema_fingerprint"),
                        row.getString("schema_uri"), row.getBytes("schema_wire"),
                        HexFormat.of().formatHex(row.getBytes("schema_sha256"))))
                        : Optional.empty();
            }
        }
    }

    /** Newly enrolled roots may only publish the original schema bytes, never a field-equivalent alternate. */
    static void verifyIfEnrolled(Connection c, PaimonCatalogProposal proposal) throws SQLException {
        var seed = selected(c, proposal.tableUuid(), proposal.branch());
        if (seed.isEmpty()) {
            try (var enrolled = c.prepareStatement("SELECT 1 FROM paimon_catalog_initial_schemas "
                    + "WHERE table_uuid=? AND branch=?")) {
                enrolled.setObject(1, proposal.tableUuid());
                enrolled.setString(2, proposal.branch());
                try (var row = enrolled.executeQuery()) {
                    if (row.next()) throw new IllegalStateException("Paimon enrolled schema is not current");
                }
            }
            return;
        }
        try (var member = c.prepareStatement("SELECT bytes,sha256 FROM paimon_catalog_members "
                + "WHERE fingerprint=? AND uri=?")) {
            member.setString(1, proposal.fingerprint());
            member.setString(2, seed.orElseThrow().objectUri());
            try (var row = member.executeQuery()) {
                var exact = seed.orElseThrow();
                if (!row.next() || row.getLong("bytes") != exact.wire().length
                        || !org.pangrova.common.crypto.Sha256Digests.equalSha256(exact.sha256(),
                                HexFormat.of().formatHex(row.getBytes("sha256"))) || row.next()) {
                    throw new IllegalStateException("Paimon membership differs from the original schema declaration");
                }
            }
        }
    }
}
