package org.pangrova.persistence.coordination.postgresql.membership;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;

import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.coordination.api.heartbeat.HeartbeatSnapshot;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.common.enums.StagePublicationMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * JDBC-backed worker registry using a {@code worker_registry} table.
 *
 * <p>Persists worker topology to the metadata database so that a new
 * coordinator leader can recover the full worker set immediately after
 * failover, without waiting for heartbeat cycles to rebuild it.</p>
 *
 * <p>Follows the same patterns as {@link JdbcDistributedLease}:
 * static SQL constants, DataSource constructor injection, SLF4J
 * structured logging, try-with-resources for all JDBC resources,
 * and SQLException wrapping into RuntimeException.</p>
 */
public final class JdbcWorkerRegistry implements WorkerRegistry {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcWorkerRegistry.class);

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final TypeReference<List<String>> LIST_TYPE = new TypeReference<>() {};

    private static final String SQL_INSERT =
            "INSERT INTO worker_registry "
                    + "(worker_id, host, http_port, transport_port, protocol_version, "
                    + "rack_id, data_locality, memory_pressure, cpu_utilization, "
                    + "in_flight_task_count, available_memory_bytes, last_heartbeat_ms, registered_at_ms, "
                    + "result_server_port, capability_inventory_proto, copy_task_tls_port, "
                    + "admission_domain_id, incarnation_id, shuffle_mode, shuffle_provider, cdc_ingest_supported, "
                    + "stage_preparation_mode, stage_preparation_backend_sha256, stage_preparation_max_source_bytes, "
                    + "stage_preparation_allowed_mime_types) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb)";

    private static final String SQL_UPDATE_REGISTRATION =
            "UPDATE worker_registry SET host=?, http_port=?, transport_port=?, "
                    + "protocol_version=?, rack_id=?, data_locality=?, "
                    + "memory_pressure=?, cpu_utilization=?, in_flight_task_count=?, "
                    + "available_memory_bytes=?, last_heartbeat_ms=?, result_server_port=?, "
                    + "capability_inventory_proto=?, copy_task_tls_port=?, "
                    + "admission_domain_id=?, incarnation_id=?, shuffle_mode=?, shuffle_provider=?, "
                    + "cdc_ingest_supported=?, stage_preparation_mode=?, "
                    + "stage_preparation_backend_sha256=?, stage_preparation_max_source_bytes=?, "
                    + "stage_preparation_allowed_mime_types=?::jsonb WHERE worker_id=?";

    private static final String SQL_HEARTBEAT =
            "UPDATE worker_registry SET memory_pressure=?, cpu_utilization=?, "
                    + "in_flight_task_count=?, available_memory_bytes=?, last_heartbeat_ms=? "
                    + "WHERE worker_id=? AND admission_domain_id=? AND incarnation_id=? RETURNING *";

    private static final String SQL_REFRESH_REGISTRATION = SQL_INSERT
            + " ON CONFLICT (worker_id) DO UPDATE SET "
            + "host=EXCLUDED.host,"
            + "http_port=EXCLUDED.http_port,"
            + "transport_port=EXCLUDED.transport_port,"
            + "protocol_version=EXCLUDED.protocol_version,"
            + "rack_id=EXCLUDED.rack_id,"
            + "data_locality=EXCLUDED.data_locality,"
            + "memory_pressure=EXCLUDED.memory_pressure,"
            + "cpu_utilization=EXCLUDED.cpu_utilization,"
            + "in_flight_task_count=EXCLUDED.in_flight_task_count,"
            + "available_memory_bytes=EXCLUDED.available_memory_bytes,"
            + "last_heartbeat_ms=EXCLUDED.last_heartbeat_ms,"
            + "result_server_port=EXCLUDED.result_server_port,"
            + "capability_inventory_proto=EXCLUDED.capability_inventory_proto,"
            + "copy_task_tls_port=EXCLUDED.copy_task_tls_port, shuffle_mode=EXCLUDED.shuffle_mode, "
            + "shuffle_provider=EXCLUDED.shuffle_provider, cdc_ingest_supported=EXCLUDED.cdc_ingest_supported, "
            + "stage_preparation_mode=EXCLUDED.stage_preparation_mode, "
            + "stage_preparation_backend_sha256=EXCLUDED.stage_preparation_backend_sha256, "
            + "stage_preparation_max_source_bytes=EXCLUDED.stage_preparation_max_source_bytes, "
            + "stage_preparation_allowed_mime_types=EXCLUDED.stage_preparation_allowed_mime_types "
            + "WHERE worker_registry.admission_domain_id=EXCLUDED.admission_domain_id "
            + "AND worker_registry.incarnation_id=EXCLUDED.incarnation_id "
            + "AND worker_registry.stage_preparation_mode IS NOT DISTINCT FROM EXCLUDED.stage_preparation_mode "
            + "AND worker_registry.stage_preparation_backend_sha256 IS NOT DISTINCT FROM "
            + "EXCLUDED.stage_preparation_backend_sha256 "
            + "AND worker_registry.stage_preparation_max_source_bytes IS NOT DISTINCT FROM "
            + "EXCLUDED.stage_preparation_max_source_bytes "
            + "AND worker_registry.stage_preparation_allowed_mime_types IS NOT DISTINCT FROM "
            + "EXCLUDED.stage_preparation_allowed_mime_types";

    private static final String SQL_UNREGISTER =
            "DELETE FROM worker_registry WHERE worker_id=? AND admission_domain_id=? AND incarnation_id=?";

    private static final String SQL_GET_ACTIVE =
            "SELECT * FROM worker_registry WHERE last_heartbeat_ms > ? "
                    + "AND admission_domain_id IS NOT NULL AND incarnation_id IS NOT NULL";

    private static final String SQL_GET_WORKER =
            "SELECT * FROM worker_registry WHERE worker_id=? "
                    + "AND admission_domain_id IS NOT NULL AND incarnation_id IS NOT NULL";

    private static final String SQL_EXPIRE_STALE =
            "DELETE FROM worker_registry WHERE last_heartbeat_ms < ?";

    // PreparedStatement parameter indices for SQL_INSERT.
    private static final int PARAM_WORKER_ID = 1;
    private static final int PARAM_HOST = 2;
    private static final int PARAM_HTTP_PORT = 3;
    private static final int PARAM_TRANSPORT_PORT = 4;
    private static final int PARAM_PROTOCOL_VERSION = 5;
    private static final int PARAM_RACK_ID = 6;
    private static final int PARAM_DATA_LOCALITY = 7;
    private static final int PARAM_MEMORY_PRESSURE = 8;
    private static final int PARAM_CPU_UTILIZATION = 9;
    private static final int PARAM_RUNNING_TASK_COUNT = 10;
    private static final int PARAM_AVAILABLE_MEMORY_BYTES = 11;
    private static final int PARAM_LAST_HEARTBEAT_MS = 12;
    private static final int PARAM_REGISTERED_AT_MS = 13;
    private static final int PARAM_RESULT_SERVER_PORT = 14;
    private static final int PARAM_CAPABILITY_INVENTORY = 15;
    private static final int PARAM_COPY_TASK_TLS_PORT = 16;
    private static final int PARAM_ADMISSION_DOMAIN = 17;
    private static final int PARAM_INCARNATION = 18;
    private static final int PARAM_SHUFFLE_MODE = 19;
    private static final int PARAM_SHUFFLE_PROVIDER = 20;
    private static final int PARAM_CDC_INGEST_SUPPORTED = 21;
    private static final int PARAM_STAGE_PREPARATION_MODE = 22;
    private static final int PARAM_STAGE_PREPARATION_SCOPE = 23;
    private static final int PARAM_STAGE_PREPARATION_MAX_BYTES = 24;
    private static final int PARAM_STAGE_PREPARATION_MIME_TYPES = 25;

    private static final int MAX_REGISTER_ATTEMPTS = 3;

    private final DataSource dataSource;

    public JdbcWorkerRegistry(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    @Override
    public void register(WorkerSnapshot worker) {
        Objects.requireNonNull(worker, "worker must not be null");
        SQLException lastFailure = null;
        for (int attempt = 1; attempt <= MAX_REGISTER_ATTEMPTS; attempt++) {
            try {
                registerOnce(worker);
                LOG.info("event=worker_registered workerId={} host={} httpPort={}",
                        worker.workerId(), worker.host(), worker.httpPort());
                return;
            } catch (SQLException failure) {
                lastFailure = failure;
                if (!isUniqueViolation(failure) || attempt == MAX_REGISTER_ATTEMPTS) {
                    break;
                }
            }
        }
        LOG.error("event=worker_register_error workerId={} error={}",
                worker.workerId(), lastFailure == null ? "unknown" : lastFailure.getMessage(),
                lastFailure);
        throw new RuntimeException(
                "Failed to register worker: " + worker.workerId(), lastFailure);
    }

    private void registerOnce(WorkerSnapshot worker) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                if (updateRegistration(conn, worker) == 0) {
                    insertRegistration(conn, worker);
                }
                conn.commit();
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(conn, failure);
                throw failure;
            }
        }
    }

    private static void insertRegistration(Connection conn, WorkerSnapshot worker)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_INSERT)) {
            bindInsert(ps, worker);
            ps.executeUpdate();
        }
    }

    private static int updateRegistration(Connection conn, WorkerSnapshot w)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_UPDATE_REGISTRATION)) {
            int parameter = 1;
            ps.setString(parameter++, w.host());
            ps.setInt(parameter++, w.httpPort());
            ps.setInt(parameter++, w.transportPort());
            ps.setInt(parameter++, w.protocolVersion());
            ps.setString(parameter++, w.rackId());
            ps.setString(parameter++, serializeList(w.dataLocality()));
            ps.setString(parameter++, w.memoryPressure());
            ps.setDouble(parameter++, w.cpuUtilization());
            ps.setInt(parameter++, w.inFlightTaskCount());
            ps.setLong(parameter++, w.availableMemoryBytes());
            ps.setLong(parameter++, w.lastHeartbeatMs());
            ps.setInt(parameter++, w.resultServerPort());
            ps.setString(parameter++, w.capabilityInventory());
            ps.setInt(parameter++, w.copyTaskTlsPort());
            ps.setString(parameter++, w.admissionDomainId());
            ps.setString(parameter++, w.incarnationId());
            ps.setString(parameter++, w.shuffleDeployment() == null ? null : w.shuffleDeployment().mode());
            ps.setString(parameter++, w.shuffleDeployment() == null ? null : w.shuffleDeployment().provider());
            ps.setBoolean(parameter++, w.cdcIngestSupported());
            bindStagePreparation(ps, parameter, parameter + 1, parameter + 2, parameter + 3, w.stagePreparation());
            parameter += 4;
            ps.setString(parameter, w.workerId());
            return ps.executeUpdate();
        }
    }

    private static void bindInsert(PreparedStatement ps, WorkerSnapshot w) throws SQLException {
        ps.setString(PARAM_WORKER_ID, w.workerId());
        ps.setString(PARAM_HOST, w.host());
        ps.setInt(PARAM_HTTP_PORT, w.httpPort());
        ps.setInt(PARAM_TRANSPORT_PORT, w.transportPort());
        ps.setInt(PARAM_PROTOCOL_VERSION, w.protocolVersion());
        ps.setString(PARAM_RACK_ID, w.rackId());
        ps.setString(PARAM_DATA_LOCALITY, serializeList(w.dataLocality()));
        ps.setString(PARAM_MEMORY_PRESSURE, w.memoryPressure());
        ps.setDouble(PARAM_CPU_UTILIZATION, w.cpuUtilization());
        ps.setInt(PARAM_RUNNING_TASK_COUNT, w.inFlightTaskCount());
        ps.setLong(PARAM_AVAILABLE_MEMORY_BYTES, w.availableMemoryBytes());
        ps.setLong(PARAM_LAST_HEARTBEAT_MS, w.lastHeartbeatMs());
        ps.setLong(PARAM_REGISTERED_AT_MS, w.registeredAtMs());
        ps.setInt(PARAM_RESULT_SERVER_PORT, w.resultServerPort());
        ps.setString(PARAM_CAPABILITY_INVENTORY, w.capabilityInventory());
        ps.setInt(PARAM_COPY_TASK_TLS_PORT, w.copyTaskTlsPort());
        ps.setString(PARAM_ADMISSION_DOMAIN, w.admissionDomainId());
        ps.setString(PARAM_INCARNATION, w.incarnationId());
        ps.setString(PARAM_SHUFFLE_MODE, w.shuffleDeployment() == null ? null : w.shuffleDeployment().mode());
        ps.setString(PARAM_SHUFFLE_PROVIDER, w.shuffleDeployment() == null ? null : w.shuffleDeployment().provider());
        ps.setBoolean(PARAM_CDC_INGEST_SUPPORTED, w.cdcIngestSupported());
        bindStagePreparation(ps, PARAM_STAGE_PREPARATION_MODE, PARAM_STAGE_PREPARATION_SCOPE,
                PARAM_STAGE_PREPARATION_MAX_BYTES, PARAM_STAGE_PREPARATION_MIME_TYPES, w.stagePreparation());
    }

    private static void bindStagePreparation(PreparedStatement ps, int modeIndex, int scopeIndex,
            int sizeIndex, int mimeIndex, StagePreparationCapability stage) throws SQLException {
        ps.setString(modeIndex, stage == null ? null : stage.mode().name());
        ps.setString(scopeIndex, stage == null ? null : stage.backendSha256());
        if (stage == null) {
            ps.setNull(sizeIndex, Types.BIGINT);
            ps.setString(mimeIndex, null);
        } else {
            ps.setLong(sizeIndex, stage.maxSourceBytes());
            ps.setString(mimeIndex, serializeList(stage.allowedMimeTypes().stream().sorted().toList()));
        }
    }

    private static boolean isUniqueViolation(SQLException failure) {
        return "23505".equals(failure.getSQLState());
    }

    @Override
    public boolean refreshRegistration(WorkerSnapshot worker) {
        Objects.requireNonNull(worker, "worker must not be null");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_REFRESH_REGISTRATION)) {
            bindInsert(ps, worker);
            return ps.executeUpdate() == 1;
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to refresh Worker registration: " + worker.workerId(), failure);
        }
    }

    @Override
    public Optional<WorkerSnapshot> heartbeat(
            WorkerRegistrationIdentity expected, HeartbeatSnapshot snapshot) {
        Objects.requireNonNull(expected, "expected must not be null");
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_HEARTBEAT)) {
            ps.setString(1, snapshot.memoryPressure());
            ps.setDouble(2, snapshot.cpuUtilization());
            ps.setInt(3, snapshot.inFlightTaskCount());
            ps.setLong(4, snapshot.availableMemoryBytes());
            ps.setLong(5, System.currentTimeMillis());
            ps.setString(6, expected.workerId());
            ps.setString(7, expected.admissionDomainId());
            ps.setString(8, expected.incarnationId());
            try (ResultSet rows = ps.executeQuery()) {
                return rows.next() ? Optional.of(mapRow(rows)) : Optional.empty();
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to update Worker heartbeat: " + expected.workerId(), failure);
        }
    }

    @Override
    public boolean unregister(org.pangrova.coordination.api.membership.WorkerRegistrationIdentity expected) {
        Objects.requireNonNull(expected, "expected must not be null");
        String workerId = expected.workerId();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_UNREGISTER)) {
            ps.setString(1, workerId);
            ps.setString(2, expected.admissionDomainId());
            ps.setString(3, expected.incarnationId());
            int deleted = ps.executeUpdate();
            if (deleted > 0) {
                LOG.info("event=worker_unregistered workerId={}", workerId);
            }
            return deleted == 1;
        } catch (SQLException e) {
            LOG.error("event=worker_unregister_error workerId={} error={}",
                    workerId, e.getMessage(), e);
            throw new RuntimeException("Failed to unregister worker: " + workerId, e);
        }
    }

    @Override
    public List<WorkerSnapshot> getActiveWorkers(Duration staleThreshold) {
        Objects.requireNonNull(staleThreshold, "staleThreshold must not be null");
        long cutoff = System.currentTimeMillis() - staleThreshold.toMillis();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_GET_ACTIVE)) {
            ps.setLong(1, cutoff);
            try (ResultSet rs = ps.executeQuery()) {
                List<WorkerSnapshot> result = new ArrayList<>();
                while (rs.next()) {
                    result.add(mapRow(rs));
                }
                return Collections.unmodifiableList(result);
            }
        } catch (SQLException e) {
            LOG.error("event=worker_get_active_error error={}", e.getMessage(), e);
            throw new RuntimeException("Failed to get active workers", e);
        }
    }

    @Override
    public Optional<WorkerSnapshot> getWorker(String workerId) {
        Objects.requireNonNull(workerId, "workerId must not be null");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_GET_WORKER)) {
            ps.setString(1, workerId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapRow(rs));
                }
                return Optional.empty();
            }
        } catch (SQLException e) {
            LOG.error("event=worker_get_error workerId={} error={}",
                    workerId, e.getMessage(), e);
            throw new RuntimeException("Failed to get worker: " + workerId, e);
        }
    }

    @Override
    public int expireStale(Duration threshold) {
        Objects.requireNonNull(threshold, "threshold must not be null");
        long cutoff = System.currentTimeMillis() - threshold.toMillis();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_EXPIRE_STALE)) {
            ps.setLong(1, cutoff);
            int deleted = ps.executeUpdate();
            if (deleted > 0) {
                LOG.info("event=worker_stale_expired count={}", deleted);
            }
            return deleted;
        } catch (SQLException e) {
            LOG.error("event=worker_expire_stale_error error={}", e.getMessage(), e);
            throw new RuntimeException("Failed to expire stale workers", e);
        }
    }

    private WorkerSnapshot mapRow(ResultSet rs) throws SQLException {
        return new WorkerSnapshot(
                rs.getString("worker_id"),
                rs.getString("host"),
                rs.getInt("http_port"),
                rs.getInt("transport_port"),
                rs.getInt("protocol_version"),
                rs.getString("rack_id"),
                deserializeList(rs.getString("data_locality")),
                rs.getString("memory_pressure"),
                rs.getDouble("cpu_utilization"),
                rs.getInt("in_flight_task_count"),
                rs.getLong("available_memory_bytes"),
                rs.getLong("last_heartbeat_ms"),
                rs.getLong("registered_at_ms"),
                rs.getInt("result_server_port"),
                null,
                rs.getString("capability_inventory_proto"),
                rs.getInt("copy_task_tls_port"),
                rs.getString("admission_domain_id"), rs.getString("incarnation_id"),
                rs.getString("shuffle_mode") == null ? null
                        : new org.pangrova.coordination.api.membership.WorkerShuffleDeployment(
                        rs.getString("shuffle_mode"), rs.getString("shuffle_provider")),
                rs.getBoolean("cdc_ingest_supported"), stagePreparation(rs)
        );
    }

    private static StagePreparationCapability stagePreparation(ResultSet row) throws SQLException {
        String mode = row.getString("stage_preparation_mode");
        String scope = row.getString("stage_preparation_backend_sha256");
        Long maxBytes = row.getObject("stage_preparation_max_source_bytes", Long.class);
        String mimeTypes = row.getString("stage_preparation_allowed_mime_types");
        // Earlier registrations retain their original scope but never imply a
        // qualified source policy for the currently installed Worker.
        if (maxBytes == null && mimeTypes == null) return null;
        if (mode == null || scope == null || maxBytes == null || mimeTypes == null) {
            throw new SQLException("Incomplete Worker Stage preparation policy");
        }
        return new StagePreparationCapability(StagePublicationMode.valueOf(mode), scope, maxBytes,
                Set.copyOf(deserializeList(mimeTypes)));
    }

    private static String serializeList(List<String> list) {
        if (list == null || list.isEmpty()) {
            return "[]";
        }
        try {
            return MAPPER.writeValueAsString(list);
        } catch (JsonProcessingException e) {
            LOG.error("event=json_serialize_error error={}", e.getMessage(), e);
            throw new RuntimeException("Failed to serialize list to JSON", e);
        }
    }

    private static List<String> deserializeList(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        try {
            return MAPPER.readValue(json, LIST_TYPE);
        } catch (JsonProcessingException e) {
            LOG.error("event=json_deserialize_error error={}", e.getMessage(), e);
            throw new RuntimeException("Failed to deserialize JSON to list", e);
        }
    }
}
