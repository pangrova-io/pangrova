package org.pangrova.testing.integration.catalog;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Drop only the response to actual PostgreSQL COMMITs recording an original Iceberg ACK or winner batch. */
final class IcebergAcknowledgementLoss {
    private enum Kind { ADOPTION, METADATA, STAGE, VERIFIED }
    private record Change(UUID reservation, Kind kind) {}

    private final List<List<Change>> lost = new ArrayList<>();
    private final List<UUID> verified = new ArrayList<>();

    private final boolean abortPair;
    private volatile List<UUID> rolledBack = List.of();

    IcebergAcknowledgementLoss() {
        this(false);
    }

    IcebergAcknowledgementLoss(boolean abortPair) {
        this.abortPair = abortPair;
    }

    DataSource wrap(DataSource original) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (ignored, method, args) -> {
                    Object result = invoke(original, method, args);
                    return result instanceof Connection connection ? track(connection) : result;
                });
    }

    private Connection track(Connection connection) {
        var pending = new ArrayList<Change>();
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (ignored, method, args) -> {
                    if (abortPair && method.getName().equals("commit") && pending.size() == 2
                            && pending.stream().allMatch(change -> change.kind() == Kind.ADOPTION)) {
                        connection.rollback();
                        rolledBack = pending.stream().map(Change::reservation).toList();
                        pending.clear();
                        throw new SQLException("Connection failed before Iceberg winner batch committed", "08006");
                    }
                    Object result = invoke(connection, method, args);
                    if (method.getName().equals("commit")) {
                        var committed = List.copyOf(pending);
                        pending.clear();
                        afterCommit(committed);
                    } else if (method.getName().equals("rollback")) {
                        pending.clear();
                    } else if (method.getName().equals("prepareStatement") && args[0] instanceof String sql) {
                        String normalized = sql.strip().replaceAll("\\s+", " ");
                        if (normalized.startsWith("INSERT INTO write_commit_reserved_objects ")
                                && normalized.contains("'ACKNOWLEDGED'")) {
                            return track((PreparedStatement) result, Kind.ADOPTION, pending);
                        }
                        if (normalized.startsWith("UPDATE write_commit_reserved_objects SET state=?,object_version=?")) {
                            var kind = normalized.contains("AND fingerprint=?") ? Kind.STAGE : Kind.METADATA;
                            return track((PreparedStatement) result, kind, pending);
                        }
                    }
                    return result;
                });
    }

    private static PreparedStatement track(PreparedStatement statement, Kind kind, List<Change> pending) {
        return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, new java.lang.reflect.InvocationHandler() {
                    private UUID slot;
                    private String state = kind == Kind.ADOPTION ? "ACKNOWLEDGED" : "";

                    @Override
                    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                        Object result = IcebergAcknowledgementLoss.invoke(statement, method, args);
                        if (method.getName().equals("setObject") && args[0].equals(kind == Kind.ADOPTION ? 1 : 3)) {
                            slot = (UUID) args[1];
                        } else if (method.getName().equals("setString") && args[0].equals(1)) {
                            state = (String) args[1];
                        } else if (method.getName().equals("executeUpdate") && Integer.valueOf(1).equals(result)) {
                            if ("ACKNOWLEDGED".equals(state)) pending.add(new Change(slot, kind));
                            if ("VERIFIED".equals(state)) pending.add(new Change(slot, Kind.VERIFIED));
                        }
                        return result;
                    }
                });
    }

    private synchronized void afterCommit(List<Change> changes) throws SQLException {
        if (changes.isEmpty()) return;
        var receipts = changes.stream().filter(change -> change.kind() != Kind.VERIFIED).toList();
        changes.stream().filter(change -> change.kind() == Kind.VERIFIED).map(Change::reservation)
                .forEach(verified::add);
        if (!receipts.isEmpty()) {
            lost.add(receipts);
            throw new SQLException("Lost PostgreSQL response after original Iceberg ACK commit", "08006");
        }
    }

    void requirePairAbsent(DataSource db) throws SQLException {
        assertThat(rolledBack).hasSize(2).doesNotHaveDuplicates();
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT 1 FROM write_commit_reserved_objects WHERE reservation IN (?,?)")) {
            query.setObject(1, rolledBack.get(0));
            query.setObject(2, rolledBack.get(1));
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isFalse();
            }
        }
    }

    synchronized void requireInitialRecovered() {
        assertThat(lost).hasSize(1);
        var batch = lost.get(0);
        assertThat(batch).hasSize(1);
        var actual = batch.get(0);
        assertThat(actual.kind()).isEqualTo(Kind.METADATA);
        assertThat(actual.reservation()).isNotNull();
        assertThat(verified).containsExactly(actual.reservation());
    }

    synchronized void requireRecovered(boolean compaction) {
        var all = lost.stream().flatMap(List::stream).toList();
        assertThat(all).extracting(Change::kind).contains(Kind.ADOPTION, Kind.METADATA);
        if (compaction) {
            assertThat(all).extracting(Change::kind).contains(Kind.STAGE);
        } else {
            assertThat(lost).anySatisfy(batch -> {
                assertThat(batch).hasSize(2);
                assertThat(batch).extracting(Change::kind).containsOnly(Kind.ADOPTION);
            });
        }
        var reservations = all.stream().map(Change::reservation).toList();
        assertThat(reservations).doesNotContainNull().doesNotHaveDuplicates();
        assertThat(verified).containsExactlyInAnyOrderElementsOf(reservations);
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
