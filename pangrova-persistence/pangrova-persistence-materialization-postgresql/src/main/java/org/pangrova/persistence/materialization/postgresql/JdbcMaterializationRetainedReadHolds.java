package org.pangrova.persistence.materialization.postgresql;

import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldOutcome;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.PhysicalIdentity;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Receipt;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Base;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Scope;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Selection;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

/** Private durable exact role acquisitions; ordinary unenrolled source pins remain independent. */
public final class JdbcMaterializationRetainedReadHolds implements MaterializationRetainedReadHoldStore {
    private static final String SELECT = """
            SELECT h.*, a.tenant_id, a.refresh_kind
            FROM materialization.retained_read_holds h
            JOIN materialization.attempts a ON a.attempt_id=h.attempt_id
            WHERE h.attempt_id=? ORDER BY h.role
            """;
    private static final String INSERT = """
            INSERT INTO materialization.retained_read_holds (attempt_id, role, execution_anchor, owner_id,
                owner_incarnation, execution_fencing_token, control_epoch, base_generation_id,
                base_producing_attempt_id, connector_id, catalog_name, schema_name, table_name, snapshot_token,
                schema_fingerprint, policy_fingerprint, observed_at, selected_snapshot, source_identity,
                catalog_sha256, table_uuid, table_location, physical_schema_sha256, pin_owner, read_relation_key)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """;
    private static final String LOCK = """
            SELECT tenant_id,base_generation_id,refresh_kind
            FROM materialization.require_retained_read_owner(?,?,?,?,?,?)
            """;
    private final JdbcMaterializationSql sql;

    public JdbcMaterializationRetainedReadHolds(DataSource dataSource) {
        sql = new JdbcMaterializationSql(dataSource);
    }

    @Override
    public RetainedReadHoldOutcome reserve(MaterializationRetainedReadHolds reservation) {
        Objects.requireNonNull(reservation, "reservation");
        return sql.inTransaction("reserve retained read holds", connection -> {
            lockScope(connection, reservation.scope());
            var existing = read(connection, reservation.scope().attempt());
            if (existing.isPresent()) {
                if (!existing.orElseThrow().reservation().equals(reservation)) throw conflict();
                return RetainedReadHoldOutcome.REPLAYED;
            }
            insert(connection, reservation);
            return RetainedReadHoldOutcome.RESERVED;
        });
    }

    @Override
    public MaterializationRetainedReadHolds reserveInterval(MaterializationRetainedReadHolds requested,
            ReaderPin reader) {
        var scope = requested.scope();
        var base = scope.base().orElseThrow();
        if (!reader.generation().equals(base.generation()) || !ReaderId.refreshAttempt(scope.attempt()).equals(
                reader.reader()) || !reader.owner().equals("materialization-attempt:" + scope.attempt().value())) {
            throw new IllegalArgumentException("Interval reader differs from its original generation or attempt");
        }
        return sql.inTransaction("reserve original interval with reader", connection -> {
            lockScope(connection, scope);
            var existing = read(connection, scope.attempt());
            if (existing.isPresent()) {
                var original = existing.orElseThrow().reservation();
                if (!requested.sameObservedInterval(original)) throw conflict();
                return original;
            }
            JdbcMaterializationReaderPins.pinIntervalReader(connection, reader);
            insert(connection, requested);
            return read(connection, scope.attempt()).orElseThrow().reservation();
        });
    }

    private static void insert(Connection connection, MaterializationRetainedReadHolds reservation)
            throws SQLException {
        try (var insert = connection.prepareStatement(INSERT)) {
            for (var selection : reservation.selections()) {
                bind(insert, reservation.scope(), selection);
                if (insert.executeUpdate() != 1) throw conflict();
            }
        }
    }

    @Override
    public Optional<Recorded> find(AttemptId attempt) {
        return assemble(sql.queryList("observe retained read holds", SELECT,
                statement -> statement.setObject(1, attempt.value()), JdbcMaterializationRetainedReadHolds::entry));
    }

    @Override
    public RetainedReadHoldState begin(Scope scope, RetainedReadRole role) {
        Objects.requireNonNull(role, "role");
        return sql.inTransaction("begin retained read acquisition", connection -> {
            lockScope(connection, scope);
            var recorded = requireRecorded(connection, scope);
            recorded.reservation().selection(role);
            var state = recorded.states().get(role);
            if (state != RetainedReadHoldState.RESERVED) return state;
            try (var statement = connection.prepareStatement("""
                    UPDATE materialization.retained_read_holds SET state='ACQUIRING'
                    WHERE attempt_id=? AND role=? AND state='RESERVED'
                    """)) {
                statement.setObject(1, scope.attempt().value());
                statement.setString(2, role.name());
                if (statement.executeUpdate() != 1) throw conflict();
            }
            return RetainedReadHoldState.ACQUIRING;
        });
    }

    @Override
    public void confirm(Scope scope, RetainedReadRole role, Receipt receipt) {
        Objects.requireNonNull(receipt, "receipt");
        sql.inTransaction("confirm retained read acquisition", connection -> {
            lockScope(connection, scope);
            var recorded = requireRecorded(connection, scope);
            if (!receipt.matches(scope, recorded.reservation().selection(role))) throw conflict();
            var state = recorded.states().get(role);
            if (state == RetainedReadHoldState.HELD) return null;
            if (state != RetainedReadHoldState.ACQUIRING) throw conflict();
            try (var statement = connection.prepareStatement("""
                    UPDATE materialization.retained_read_holds SET state='HELD', receipt_source_identity=?
                    WHERE attempt_id=? AND role=? AND state='ACQUIRING'
                    """)) {
                statement.setString(1, receipt.sourceIdentity());
                statement.setObject(2, scope.attempt().value());
                statement.setString(3, role.name());
                if (statement.executeUpdate() != 1) throw conflict();
            }
            return null;
        });
    }

    private static void lockScope(Connection connection, Scope scope) throws SQLException {
        try (var statement = connection.prepareStatement(LOCK)) {
            statement.setObject(1, scope.attempt().value());
            statement.setString(2, scope.owner().executionId());
            statement.setString(3, scope.owner().ownerId());
            statement.setString(4, scope.owner().incarnation());
            statement.setLong(5, scope.owner().fencingToken());
            statement.setLong(6, scope.controlEpoch());
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !scope.tenant().equals(rows.getString("tenant_id"))
                        || !scope.kind().name().equals(rows.getString("refresh_kind"))
                        || !Objects.equals(scope.base().map(Base::generation).map(GenerationId::value).orElse(null),
                                rows.getObject("base_generation_id", UUID.class))) {
                    throw conflict();
                }
            }
        }
    }

    private static Recorded requireRecorded(Connection connection, Scope scope) throws SQLException {
        var recorded = read(connection, scope.attempt()).orElseThrow(JdbcMaterializationRetainedReadHolds::conflict);
        if (!recorded.reservation().scope().equals(scope)) throw conflict();
        return recorded;
    }

    static Optional<Recorded> read(Connection connection, AttemptId attempt) throws SQLException {
        try (var statement = connection.prepareStatement(SELECT)) {
            statement.setObject(1, attempt.value());
            try (var rows = statement.executeQuery()) {
                List<Entry> entries = new ArrayList<>(3);
                while (rows.next()) entries.add(entry(rows));
                return assemble(entries);
            }
        }
    }

    private static Optional<Recorded> assemble(List<Entry> entries) {
        if (entries.isEmpty()) return Optional.empty();
        Scope scope = entries.get(0).scope();
        var selections = new EnumMap<RetainedReadRole, Selection>(RetainedReadRole.class);
        var states = new EnumMap<RetainedReadRole, RetainedReadHoldState>(RetainedReadRole.class);
        for (var entry : entries) {
            if (!scope.equals(entry.scope()) || selections.put(entry.selection().role(), entry.selection()) != null) {
                throw conflict();
            }
            states.put(entry.selection().role(), entry.state());
        }
        var reservation = new MaterializationRetainedReadHolds(scope, List.copyOf(selections.values()));
        return Optional.of(new Recorded(reservation, states));
    }

    private record Entry(Scope scope, Selection selection, RetainedReadHoldState state) {}

    private static Entry entry(ResultSet row) throws SQLException {
        UUID base = row.getObject("base_generation_id", UUID.class);
        UUID producing = row.getObject("base_producing_attempt_id", UUID.class);
        if ((base == null) != (producing == null)) throw conflict();
        var scope = new Scope(new AttemptId(row.getObject("attempt_id", UUID.class)),
                new Owner(row.getString("execution_anchor"), row.getString("owner_id"),
                    row.getString("owner_incarnation"), row.getLong("execution_fencing_token")),
                row.getLong("control_epoch"), RefreshKind.valueOf(row.getString("refresh_kind")),
                Optional.ofNullable(base)
                    .map(id -> new Base(new GenerationId(id), new AttemptId(producing))), row.getString("tenant_id"));
        var source = new SourceRef(row.getString("connector_id"), row.getString("catalog_name"),
                row.getString("schema_name"), row.getString("table_name"));
        var snapshot = new SourceSnapshotRef(source.connectorId(), row.getString("snapshot_token"),
                row.getString("schema_fingerprint"), row.getString("policy_fingerprint"),
                Instant.parse(row.getString("observed_at")), true);
        var identity = new PhysicalIdentity(row.getString("catalog_sha256"), row.getObject("table_uuid", UUID.class),
                row.getString("table_location"), row.getString("physical_schema_sha256"));
        var selection = new Selection(RetainedReadRole.valueOf(row.getString("role")), source, snapshot,
                row.getLong("selected_snapshot"), row.getString("source_identity"), identity,
                Optional.ofNullable(row.getString("read_relation_key")));
        var state = RetainedReadHoldState.valueOf(row.getString("state"));
        if (!scope.pinOwner(selection.role()).equals(row.getString("pin_owner"))
                || (state == RetainedReadHoldState.HELD
                    && !selection.sourceIdentity().equals(row.getString("receipt_source_identity")))) {
            throw conflict();
        }
        return new Entry(scope, selection, state);
    }

    private static void bind(PreparedStatement statement, Scope scope, Selection selection) throws SQLException {
        var owner = scope.owner();
        var source = selection.source();
        var snapshot = selection.snapshot();
        var identity = selection.identity();
        int i = 1;
        statement.setObject(i++, scope.attempt().value());
        statement.setString(i++, selection.role().name());
        statement.setString(i++, owner.executionId());
        statement.setString(i++, owner.ownerId());
        statement.setString(i++, owner.incarnation());
        statement.setLong(i++, owner.fencingToken());
        statement.setLong(i++, scope.controlEpoch());
        statement.setObject(i++, scope.base().map(Base::generation).map(GenerationId::value).orElse(null));
        statement.setObject(i++, scope.base().map(Base::producingAttempt).map(AttemptId::value).orElse(null));
        statement.setString(i++, source.connectorId());
        statement.setString(i++, source.catalog());
        statement.setString(i++, source.schema());
        statement.setString(i++, source.table());
        statement.setString(i++, snapshot.snapshotToken());
        statement.setString(i++, snapshot.schemaFingerprint());
        statement.setString(i++, snapshot.policyFingerprint());
        statement.setString(i++, snapshot.observedAt().toString());
        statement.setLong(i++, selection.selectedSnapshot());
        statement.setString(i++, selection.sourceIdentity());
        statement.setString(i++, identity.catalogSha256());
        statement.setObject(i++, identity.tableUuid());
        statement.setString(i++, identity.location());
        statement.setString(i++, identity.schemaSha256());
        statement.setString(i++, scope.pinOwner(selection.role()));
        statement.setString(i, selection.readRelationKey().orElse(null));
    }

    private static MaterializationException conflict() {
        return MaterializationException.requestRejected("Conflicting retained read hold authority or receipt");
    }
}
