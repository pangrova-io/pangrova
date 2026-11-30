package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.columns;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.require;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireIntent;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.setColumns;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.transaction;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.canonicalInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setNullableInstant;

/** Exact, durable read cohort: never infer worker drain from client close or a deadline. */
final class JdbcTrainingReadLeases {
    private static final String WHERE_READ = " WHERE tenant_id=? AND read_id=?";
    private final DataSource dataSource;
    private final GenerationTransactionAuthority authority;
    private final ExecutionTransactionFence executionFence;

    JdbcTrainingReadLeases(DataSource dataSource, GenerationTransactionAuthority authority,
            ExecutionTransactionFence executionFence) {
        this.dataSource = dataSource;
        this.authority = authority;
        this.executionFence = executionFence;
    }

    ReadLease prepare(ReadRequest request, Intent intent, Instant now) {
        return transaction(dataSource, connection -> {
            String tenant = request.key().id().tenantId();
            if (!request.principal().equals(intent.principal())) {
                throw new IllegalStateException("Read actor differs from immutable publication authority");
            }
            authority.requireCurrent(connection, tenant, intent.principal(), intent.authorizationScope());
            requireOwner(connection, request);
            var version = require(connection, request.key(), true);
            requireIntent(version, intent);
            var published = version.published().orElseThrow(
                    () -> new IllegalStateException("Training Dataset is not published"));
            var definition = version.definition();
            if (version.state() != State.PUBLISHED || !definition.retentionUntil().isAfter(now)
                    || !request.expiresAt().isAfter(now) || request.expiresAt().isAfter(definition.retentionUntil())
                    || !published.manifestSha256().equals(request.manifestSha256())
                    || request.stop() > published.rowCount() || !definition.columns().containsAll(request.columns())) {
                throw new IllegalStateException("Training Dataset read does not match a live published range");
            }
            String generation = version.export().orElseThrow().generation();
            var existing = find(connection, tenant, request.readId(), true);
            if (existing.isPresent()) {
                var lease = existing.orElseThrow();
                requireExact(lease, request);
                if (!lease.generation().equals(generation) || lease.state() != ReadState.PREPARING) {
                    throw new IllegalStateException("Read identity is no longer preparable");
                }
                return lease;
            }
            insert(connection, request, generation, now);
            return new ReadLease(request, generation, ReadState.PREPARING);
        });
    }

    private static void insert(Connection connection, ReadRequest request, String generation, Instant now)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO training_dataset_read_leases (tenant_id,read_id,catalog_name,schema_name,
                    dataset_name,version,generation,manifest_sha256,principal,range_start,range_stop,
                    projection_json,worker_id,worker_incarnation,owner_id,owner_incarnation,owner_fence,
                    expires_at,created_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            int i = 1;
            var id = request.key().id();
            statement.setString(i++, id.tenantId());
            statement.setString(i++, request.readId());
            statement.setString(i++, id.catalogName());
            statement.setString(i++, id.schemaName());
            statement.setString(i++, id.datasetName());
            statement.setLong(i++, request.key().version());
            statement.setString(i++, generation);
            statement.setString(i++, request.manifestSha256());
            statement.setString(i++, request.principal());
            statement.setLong(i++, request.start());
            statement.setLong(i++, request.stop());
            setColumns(statement, i++, request.columns());
            statement.setString(i++, request.workerId());
            statement.setString(i++, request.workerIncarnation());
            statement.setString(i++, request.ownerId());
            statement.setString(i++, request.ownerIncarnation());
            statement.setLong(i++, request.ownerFence());
            setInstant(statement, i++, request.expiresAt());
            setInstant(statement, i++, now);
            setInstant(statement, i, now);
            one(statement, "prepare read");
        }
    }

    Optional<ReadLease> find(String tenant, String readId) {
        return transaction(dataSource, connection -> find(connection, tenant, readId, false));
    }

    Optional<ReadLease> findByExecution(String readId) {
        return transaction(dataSource, connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT * FROM training_dataset_read_leases WHERE read_id=?")) {
                statement.setString(1, readId);
                try (var rows = statement.executeQuery()) {
                    return rows.next() ? Optional.of(map(rows)) : Optional.empty();
                }
            }
        });
    }

    boolean activate(ReadRequest request, Instant now) {
        return transaction(dataSource, connection -> {
            var intent = require(connection, request.key(), false).intent().orElseThrow();
            authority.requireCurrent(connection, request.key().id().tenantId(), intent.principal(),
                    intent.authorizationScope());
            requireOwner(connection, request);
            var version = require(connection, request.key(), true);
            requireIntent(version, intent);
            if (version.state() != State.PUBLISHED || !request.expiresAt().isAfter(now)
                    || !version.definition().retentionUntil().isAfter(now)) {
                return false;
            }
            var lease = find(connection, request.key().id().tenantId(), request.readId(), true).orElseThrow();
            requireExact(lease, request);
            if (lease.state() == ReadState.ACTIVE) {
                return true;
            }
            if (lease.state() != ReadState.PREPARING) {
                return false;
            }
            updateState(connection, request.key().id().tenantId(), request.readId(), ReadState.ACTIVE, now);
            return true;
        });
    }

    Optional<ReadLease> close(String tenant, String readId, String principal, Instant now) {
        return transaction(dataSource, connection -> {
            Optional<ReadLease> initial = find(connection, tenant, readId, false);
            if (initial.isEmpty()) {
                return Optional.empty();
            }
            // All retirement/read paths share the same version row before lease rows.
            require(connection, initial.orElseThrow().request().key(), true);
            var lease = find(connection, tenant, readId, true).orElseThrow();
            if (!lease.request().principal().equals(principal)) {
                throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                        "Training Dataset read does not belong to the actor");
            }
            if (lease.state() == ReadState.PREPARING || lease.state() == ReadState.ACTIVE) {
                updateState(connection, tenant, readId, ReadState.CLOSING, now);
                return Optional.of(new ReadLease(lease.request(), lease.generation(), ReadState.CLOSING));
            }
            return Optional.of(lease);
        });
    }

    boolean drained(ReadRequest request, Instant now) {
        return transaction(dataSource, connection -> {
            require(connection, request.key(), true);
            var existing = find(connection, request.key().id().tenantId(), request.readId(), true);
            if (existing.isEmpty()) {
                return false;
            }
            var lease = existing.orElseThrow();
            requireExact(lease, request);
            if (lease.state() == ReadState.DRAINED) {
                return true;
            }
            updateState(connection, request.key().id().tenantId(), request.readId(), ReadState.DRAINED, now);
            return true;
        });
    }

    private static void updateState(Connection connection, String tenant, String readId, ReadState state, Instant now)
            throws SQLException {
        try (var statement = connection.prepareStatement("UPDATE training_dataset_read_leases SET state=?,"
                + "updated_at=?,drained_at=?" + WHERE_READ)) {
            statement.setString(1, state.name());
            setInstant(statement, 2, now);
            setNullableInstant(statement, 3, state == ReadState.DRAINED ? now : null);
            statement.setString(4, tenant);
            statement.setString(5, readId);
            one(statement, "update read state");
        }
    }

    private static Optional<ReadLease> find(Connection connection, String tenant, String readId, boolean lock)
            throws SQLException {
        try (var statement = lock
                ? connection.prepareStatement("SELECT * FROM training_dataset_read_leases" + WHERE_READ + " FOR UPDATE")
                : connection.prepareStatement("SELECT * FROM training_dataset_read_leases" + WHERE_READ)) {
            statement.setString(1, tenant);
            statement.setString(2, readId);
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(map(rows)) : Optional.empty();
            }
        }
    }

    private static ReadLease map(ResultSet row) throws SQLException {
        var key = new Key(new TrainingDatasetId(row.getString("tenant_id"), row.getString("catalog_name"),
                row.getString("schema_name"), row.getString("dataset_name")), row.getLong("version"));
        var request = new ReadRequest(key, row.getString("manifest_sha256"), row.getString("principal"),
                row.getString("read_id"), row.getLong("range_start"), row.getLong("range_stop"),
                columns(row, "projection_json"), row.getString("worker_id"), row.getString("worker_incarnation"),
                row.getString("owner_id"), row.getString("owner_incarnation"), row.getLong("owner_fence"),
                getInstant(row, "expires_at"));
        return new ReadLease(request, row.getString("generation"), ReadState.valueOf(row.getString("state")));
    }

    private void requireOwner(Connection connection, ReadRequest request) throws SQLException {
        executionFence.requireCurrent(connection, request.readId(), request.ownerId(),
                request.ownerIncarnation(), request.ownerFence());
    }

    private static void requireExact(ReadLease lease, ReadRequest expected) {
        var canonical = new ReadRequest(expected.key(), expected.manifestSha256(), expected.principal(),
                expected.readId(), expected.start(), expected.stop(), expected.columns(), expected.workerId(),
                expected.workerIncarnation(), expected.ownerId(), expected.ownerIncarnation(),
                expected.ownerFence(), canonicalInstant(expected.expiresAt()));
        if (!lease.request().equals(canonical)) {
            throw new IllegalStateException("Stale or different Training Dataset read owner");
        }
    }
}
