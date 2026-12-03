package org.pangrova.connector.iceberg;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** Isolated PostgreSQL contract fixture, using a separate committed statement per authoritative transition. */
final class IcebergReceiptLedgerFixture implements IcebergReservedObjectWriter.Ledger, AutoCloseable {
    private static final String MATCH = "slot=? AND execution=? AND namespace=? AND root=? AND uri=? AND bytes=? AND sha=?";
    private final String url;
    private final String user;
    private final String password;
    private final String schema = "iceberg_receipts_" + UUID.randomUUID().toString().replace("-", "");
    private final String table = schema + ".slots";
    boolean failConfirmation;

    IcebergReceiptLedgerFixture(String url, String user, String password) throws SQLException {
        this.url = url;
        this.user = user;
        this.password = password;
        try (var connection = connection(); var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE TABLE " + table + """
                    (slot uuid PRIMARY KEY, execution text NOT NULL, namespace text NOT NULL, root text NOT NULL,
                    uri text NOT NULL, bytes bigint NOT NULL, sha text NOT NULL, state text NOT NULL,
                    provider text, physical_key text, version text, UNIQUE (namespace, uri))
                    """);
        }
    }

    private Connection connection() throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }

    @Override
    public IcebergReservedObjectWriter.Slot reserve(String execution, CatalogObjectMembership.Scope scope,
            String uri, long bytes, String sha) throws IOException {
        var slot = new IcebergReservedObjectWriter.Slot(UUID.randomUUID(), execution, scope, uri, bytes, sha);
        try (var connection = connection(); var statement = connection.prepareStatement("INSERT INTO " + table
                + " (slot,execution,namespace,root,uri,bytes,sha,state) VALUES (?, ?, ?, ?, ?, ?, ?, 'RESERVED')")) {
            bind(statement, 1, slot);
            requireOne(statement.executeUpdate());
            return slot;
        } catch (SQLException error) {
            throw new IOException("Fixture reservation failed", error);
        }
    }

    @Override public void start(IcebergReservedObjectWriter.Slot slot) throws IOException {
        transition(slot, "UPDATE " + table + " SET state='STARTED' WHERE " + MATCH + " AND state='RESERVED'");
    }

    private void transition(IcebergReservedObjectWriter.Slot slot, String sql) throws IOException {
        try (var connection = connection(); var statement = connection.prepareStatement(sql)) {
            bind(statement, 1, slot);
            requireOne(statement.executeUpdate());
        } catch (SQLException error) {
            throw new IOException("Fixture reservation transition failed", error);
        }
    }

    @Override public void acknowledge(IcebergReservedObjectWriter.Slot slot, ExactObjectRevision revision)
            throws IOException {
        try (var connection = connection(); var statement = connection.prepareStatement("UPDATE " + table
                + " SET state='ACKNOWLEDGED',provider=?,physical_key=?,version=? WHERE " + MATCH
                + " AND state='STARTED'")) {
            statement.setString(1, revision.provider().name());
            statement.setString(2, revision.objectKey());
            statement.setString(3, revision.versionId());
            bind(statement, 4, slot);
            requireOne(statement.executeUpdate());
        } catch (SQLException error) {
            throw new IOException("Fixture original ACK persistence failed", error);
        }
    }

    @Override public ExactObjectRevision acknowledged(IcebergReservedObjectWriter.Slot slot) throws IOException {
        try (var connection = connection(); var statement = connection.prepareStatement("SELECT provider,physical_key,version FROM "
                + table + " WHERE " + MATCH + " AND state IN ('ACKNOWLEDGED','VERIFIED')")) {
            bind(statement, 1, slot);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IOException("No durable original ACK");
                return new ExactObjectRevision(StorageType.valueOf(rows.getString(1)), slot.scope().namespaceId(),
                        rows.getString(2), rows.getString(3), slot.size());
            }
        } catch (SQLException error) {
            throw new IOException("Fixture ACK lookup failed", error);
        }
    }

    @Override public CatalogObjectMembership.Receipt confirm(IcebergReservedObjectWriter.Slot slot,
            ExactObjectRevision revision, String digest) throws IOException {
        if (failConfirmation) throw new IOException("fixture confirmation interruption");
        if (!slot.sha256().equals(digest)) throw new IOException("Fixture digest differs");
        try (var connection = connection(); var statement = connection.prepareStatement("UPDATE " + table
                + " SET state='VERIFIED' WHERE " + MATCH
                + " AND provider=? AND physical_key=? AND version=? AND state IN ('ACKNOWLEDGED','VERIFIED')")) {
            int next = bind(statement, 1, slot);
            statement.setString(next++, revision.provider().name());
            statement.setString(next++, revision.objectKey());
            statement.setString(next, revision.versionId());
            requireOne(statement.executeUpdate());
            return new CatalogObjectMembership.Receipt(slot.scope().namespaceId(), slot.uri(),
                    revision.versionId(), slot.size(), digest);
        } catch (SQLException error) {
            throw new IOException("Fixture verification write failed", error);
        }
    }

    private static int bind(PreparedStatement statement, int index, IcebergReservedObjectWriter.Slot slot)
            throws SQLException {
        statement.setObject(index++, slot.id());
        statement.setString(index++, slot.execution());
        statement.setString(index++, slot.scope().namespaceId());
        statement.setString(index++, slot.scope().tableRoot());
        statement.setString(index++, slot.uri());
        statement.setLong(index++, slot.size());
        statement.setString(index++, slot.sha256());
        return index;
    }

    private static void requireOne(int count) throws IOException {
        if (count != 1) throw new IOException("Fixture durable state did not permit exact transition");
    }

    String state(String uri) throws IOException {
        try (var connection = connection(); var statement = connection.prepareStatement("SELECT state FROM " + table
                + " WHERE uri=?")) {
            statement.setString(1, uri);
            try (var rows = statement.executeQuery()) {
                return rows.next() ? rows.getString(1) : null;
            }
        } catch (SQLException error) {
            throw new IOException(error);
        }
    }

    IcebergReservedObjectWriter.Slot slot(String uri) throws IOException {
        try (var connection = connection(); var statement = connection.prepareStatement("SELECT * FROM " + table
                + " WHERE uri=?")) {
            statement.setString(1, uri);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IOException("No durable slot");
                return readSlot(rows);
            }
        } catch (SQLException error) {
            throw new IOException(error);
        }
    }

    private static IcebergReservedObjectWriter.Slot readSlot(ResultSet rows) throws SQLException {
        return new IcebergReservedObjectWriter.Slot(rows.getObject("slot", UUID.class), rows.getString("execution"),
                new CatalogObjectMembership.Scope(rows.getString("namespace"), rows.getString("root")),
                rows.getString("uri"), rows.getLong("bytes"), rows.getString("sha"));
    }

    Map<String, CatalogObjectMembership.Receipt> verified(String execution, CatalogObjectMembership.Scope scope)
            throws IOException {
        try (var connection = connection(); var statement = connection.prepareStatement("SELECT * FROM " + table
                + " WHERE execution=? AND namespace=? AND root=? AND state='VERIFIED'")) {
            statement.setString(1, execution);
            statement.setString(2, scope.namespaceId());
            statement.setString(3, scope.tableRoot());
            Map<String, CatalogObjectMembership.Receipt> result = new HashMap<>();
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var slot = readSlot(rows);
                    result.put(slot.uri(), new CatalogObjectMembership.Receipt(scope.namespaceId(), slot.uri(),
                            rows.getString("version"), slot.size(), slot.sha256()));
                }
            }
            return Map.copyOf(result);
        } catch (SQLException error) {
            throw new IOException(error);
        }
    }

    @Override public void close() throws SQLException {
        try (var connection = connection(); var statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA " + schema + " CASCADE");
        }
    }
}
