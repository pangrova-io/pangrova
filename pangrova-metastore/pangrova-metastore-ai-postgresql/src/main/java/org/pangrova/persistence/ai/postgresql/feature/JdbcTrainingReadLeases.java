package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.persistence.ai.postgresql.enums.TrainingReadLeasePurpose;
import org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadIdentity;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ClosingReadCursor;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ClosingReadPage;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPlanningReceipt;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualifications;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;

import javax.sql.DataSource;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Objects;
import java.util.function.Function;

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
final class JdbcTrainingReadLeases implements SnapshotQualifications {

    private static final int MAX_RECOVERY_READS = 256;
    private static final String WHERE_READ = " WHERE tenant_id=? AND read_id=? AND read_purpose=?";
    private static final String WHERE_DATA_READ = " WHERE tenant_id=? AND read_id=?"
            + " AND read_purpose IN ('PUBLIC','MATERIALIZED_QUALIFICATION')";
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
        return prepare(request, intent, now, TrainingReadLeasePurpose.PUBLIC, null, null);
    }

    ReadLease prepareDerivedSnapshotRead(ReadRequest request, Intent intent, UserIdentity subject,
            DatasetDerivedMediaAuthority expected, Instant now) {
        if (subject == null || expected == null || request.derivedReadBinding().isEmpty()
                || !request.derivedReadBinding().orElseThrow()
                        .equals(DatasetDerivedMediaAuthority.DerivedMediaReadIdentity.of(expected))) {
            throw new IllegalStateException("Derived read requires its exact authenticated ancestry qualification");
        }
        return prepare(request, intent, now, TrainingReadLeasePurpose.PUBLIC, subject, expected);
    }

    /** Internal ancestry qualification only; it never installs or activates a public read. */
    void requireDerivedSnapshotAncestryQualification(ReadRequest request, Intent intent,
            org.pangrova.security.api.identity.UserIdentity authenticatedSubject,
            org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority expected, Instant now) {
        if (request.strategy() != TrainingDatasetReadStrategy.SNAPSHOT || authenticatedSubject == null
                || !request.principal().equals(authenticatedSubject.principal())
                || !request.principal().equals(intent.principal())) {
            throw new IllegalStateException("Derived snapshot qualification differs from its authenticated reader");
        }
        transaction(dataSource, connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            authorize(connection, request.key(), intent);
            var owner = requireOwner(connection, request);
            var version = JdbcTrainingDatasetLifecycleStore.requireShared(connection, request.key());
            requireIntent(version, intent);
            requireDerivedAdmission(connection, request, version, owner, authenticatedSubject, expected, now);
            return null;
        });
    }

    private static void requireDerivedAdmission(Connection connection, ReadRequest request, Version version,
            org.pangrova.execution.api.ownership.ExecutionAnchor owner, UserIdentity subject,
            DatasetDerivedMediaAuthority expected, Instant now) throws SQLException {
        if (subject == null || !request.principal().equals(subject.principal())
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || version.state() != TrainingDatasetState.PUBLISHED
                || version.pinState() != TrainingDatasetPinState.PINNED || !request.expiresAt().isAfter(now)
                || request.expiresAt().isAfter(owner.expiresAt())
                || request.expiresAt().isAfter(version.definition().retentionUntil())
                || !version.readManifestSha256().filter(request.manifestSha256()::equals).isPresent()
                || !matchesReadShape(version, request)) {
            throw new IllegalStateException("Derived snapshot qualification no longer matches its live owner");
        }
        JdbcDatasetMediaApprovalChain.lockRows(connection, request.key());
        JdbcDatasetDerivedMediaAuthority.requireReadAncestry(connection, request.key(), version,
                DatasetDerivedMediaAuthority.subjectSha256(subject), expected, now);
    }

    ReadLease prepareMaterializedQualification(ReadRequest request, Intent intent, Instant now) {
        return prepare(request, intent, now, TrainingReadLeasePurpose.MATERIALIZED_QUALIFICATION, null, null);
    }

    private ReadLease prepare(ReadRequest request, Intent intent, Instant now, TrainingReadLeasePurpose purpose,
            UserIdentity authenticatedSubject, DatasetDerivedMediaAuthority expected) {
        if (request.derivedReadBinding().isPresent() != (expected != null)) {
            throw new IllegalStateException("Derived read requires its exact authenticated ancestry qualification");
        }
        return transaction(dataSource, connection -> {
            String tenant = request.key().id().tenantId();
            if (!request.principal().equals(intent.principal())) {
                throw new IllegalStateException("Read actor differs from immutable publication authority");
            }
            if (expected != null) JdbcDatasetPagedMediaAuthorization.lock(connection);
            authority.requireCurrent(connection, tenant, intent.principal(), intent.authorizationScope());
            var owner = requireOwner(connection, request);
            var version = require(connection, request.key(), true);
            requireIntent(version, intent);
            var definition = version.definition();
            boolean typedCandidate = definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED
                    && !definition.publicSourceVector()
                    && DatasetTypedMaterializedQualification.inventory(
                            JdbcDatasetDefinitions.requireLogical(connection, request.key())).isPresent();
            if (typedCandidate && purpose != TrainingReadLeasePurpose.MATERIALIZED_QUALIFICATION) {
                throw new IllegalStateException("Private typed qualification has no public read lease");
            }
            if (definition.privateSingletonQualification() || version.state() != TrainingDatasetState.PUBLISHED
                    || !definition.retentionUntil().isAfter(now)
                    || !request.expiresAt().isAfter(now) || request.expiresAt().isAfter(definition.retentionUntil())
                    || definition.strategy() != request.strategy()
                    || !version.readManifestSha256().filter(request.manifestSha256()::equals).isPresent()
                    || !matchesReadShape(version, request)) {
                throw new IllegalStateException("Training Dataset read does not match a live published range");
            }
            // Preserve the original public delivery guard even after ancestry qualification.
            requireDerivedMediaApproval(connection, request, now);
            if (expected != null) {
                requireDerivedAdmission(connection, request, version, owner, authenticatedSubject, expected, now);
            }
            if (purpose == TrainingReadLeasePurpose.MATERIALIZED_QUALIFICATION) {
                requireMaterializedQualification(connection, version, request.key(), typedCandidate);
            } else if (definition.publicSourceVector()
                    && definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED) {
                var members = JdbcDatasetSourceHolds.find(connection, request.key());
                if (!definition.publicMaterializedVector(members.size())
                        || members.stream().anyMatch(member -> member.state()
                                != org.pangrova.ai.control.enums.TrainingDatasetPinState.PINNED)) {
                    throw new IllegalStateException("Public materialized read requires every pinned retained member");
                }
            }
            String generation = version.export().map(value -> value.generation()).orElse(null);
            var existing = find(connection, tenant, request.readId(), true, purpose);
            if (existing.isPresent()) {
                var lease = existing.orElseThrow();
                requireExact(lease, request);
                if (!java.util.Objects.equals(lease.generation(), generation)
                    || lease.state() != TrainingDatasetReadState.PREPARING) {
                    throw new IllegalStateException("Read identity is no longer preparable");
                }
                return lease;
            }
            insert(connection, request, generation, now, purpose);
            return new ReadLease(request, generation, TrainingDatasetReadState.PREPARING);
        });
    }

    /** Use the original recursive media authority, including withdrawals on any data ancestor.
     * Lock the live ancestor rows first, then use a fresh READ COMMITTED statement: a writer that
     * held a source version lock may have committed a withdrawal while this read was waiting.
     */
    private static void requireDerivedMediaApproval(Connection connection, ReadRequest request, Instant now)
            throws SQLException {
        requireDerivedMediaApproval(connection, request, now, false);
    }

    private static void requireDerivedMediaApproval(Connection connection, ReadRequest request, Instant now,
            boolean closingProbe) throws SQLException {
        if (request.strategy() != TrainingDatasetReadStrategy.SNAPSHOT) return;
        var key = request.key();
        if (!JdbcDatasetMediaApprovalChain.hasDerivation(connection, key)) {
            if (request.derivedReadBinding().isPresent()) throw derivedReadDenied();
            return;
        }
        if (request.derivedReadBinding().isEmpty()) {
            JdbcDatasetMediaApprovalChain.requireSupportedDelivery(connection, key);
        }
        if (closingProbe) {
            // Target first, preserving the original prepare/activate/close order.
            require(connection, key, true);
        }
        JdbcDatasetMediaApprovalChain.lockRows(connection, key);
        if (!JdbcDatasetMediaApprovalChain.available(connection, key, request.manifestSha256(), now)) {
            throw derivedReadDenied();
        }
        if (JdbcDatasetDerivedMediaAuthority.requiresReadBinding(connection, key)) {
            var binding = request.derivedReadBinding().orElseThrow(JdbcTrainingReadLeases::derivedReadDenied);
            try {
                JdbcDatasetDerivedMediaAuthority.requireReadBinding(connection, key,
                        JdbcTrainingDatasetLifecycleStore.requireShared(connection, key), binding, now);
            } catch (JdbcDatasetDerivedMediaAuthority.AuthorityUnavailable denied) {
                throw derivedReadDenied();
            }
        } else if (request.derivedReadBinding().isPresent()) {
            throw derivedReadDenied();
        }
    }

    private static org.pangrova.security.api.exception.AuthorizationDeniedException derivedReadDenied() {
        return new org.pangrova.security.api.exception.AuthorizationDeniedException(
                "Derived Dataset access requires its original retained media lineage and approvals");
    }

    private static void requireMaterializedQualification(Connection connection,
            TrainingDatasetLifecycleStore.Version version, Key key, boolean typedCandidate) throws SQLException {
        var members = JdbcDatasetSourceHolds.find(connection, key);
        boolean privateSingleton = typedCandidate && members.size() == 1
                && !version.definition().publicSourceVector()
                && !version.definition().privateSingletonQualification()
                && version.definition().source().location().startsWith("s3://");
        if (!(privateSingleton || version.definition().privateMaterializedVector(members.size()))
                || members.stream().anyMatch(member -> member.state()
                        != org.pangrova.ai.control.enums.TrainingDatasetPinState.PINNED)) {
            throw new IllegalStateException("Materialized qualification requires all retained source members");
        }
    }

    private static boolean matchesReadShape(
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version version, ReadRequest request) {
        if (request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT) {
            return request.columns().equals(version.definition().columns()) && version.snapshot().isPresent();
        }
        return version.definition().columns().containsAll(request.columns())
                && version.published().isPresent() && request.stop() <= version.published().orElseThrow().rowCount();
    }

    @Override
    public SnapshotQualificationReceipt recordQualification(Key key, Intent intent, Instant now,
            Function<SnapshotPlanningReceipt, String> inspectCoverage) {
        Objects.requireNonNull(inspectCoverage, "metadata coverage inspection");
        return transaction(dataSource, connection -> {
            authorize(connection, key, intent);
            var draft = JdbcDatasetSnapshotPlanning.inspect(connection, key, intent, now, receipt ->
                    new SnapshotQualificationReceipt(receipt.manifestSha256(), inspectCoverage.apply(receipt),
                            receipt.members().size(), now));
            authorize(connection, key, intent);
            return JdbcDatasetSnapshotPlanning.record(connection, key, draft);
        });
    }

    @Override
    public ReadLease prepareQualification(ReadRequest request, Intent intent, Instant now,
            Function<SnapshotPlanningReceipt, String> inspectCoverage) {
        Objects.requireNonNull(inspectCoverage, "live metadata coverage inspection");
        if (request.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !request.principal().equals(intent.principal())) {
            throw new IllegalArgumentException("Qualification read requires its exact snapshot actor");
        }
        return transaction(dataSource, connection -> {
            authorize(connection, request.key(), intent);
            requireOwner(connection, request);
            requireOrdinaryQuerySlot(connection, request);
            JdbcDatasetSnapshotPlanning.inspect(connection, request.key(), intent, now, receipt -> {
                requireQualificationShape(receipt.version(), request, now);
                var frozen = qualification(connection, request.key());
                if (!receipt.manifestSha256().equals(request.manifestSha256())
                        || !frozen.manifestSha256().equals(receipt.manifestSha256())) {
                    throw new IllegalStateException("Qualification read differs from its exact retained vector");
                }
                var current = new SnapshotQualificationReceipt(receipt.manifestSha256(),
                        inspectCoverage.apply(receipt), receipt.members().size(), now);
                JdbcDatasetSnapshotPlanning.requireSame(frozen, current);
                return receipt;
            });
            // External connector I/O held the parent row. Recheck the current authorities before inserting
            // a private preparatory lease, never an ACTIVE read or an execution dispatch receipt.
            authorize(connection, request.key(), intent);
            requireOwner(connection, request);
            requireOrdinaryQuerySlot(connection, request);
            var old = find(connection, request.key().id().tenantId(), request.readId(), true,
                TrainingReadLeasePurpose.QUALIFICATION);
            if (old.isPresent()) {
                var admitted = old.orElseThrow();
                requireExact(admitted, request);
                if (admitted.state() != TrainingDatasetReadState.PREPARING) {
                    throw new IllegalStateException("Qualification read identity is no longer preparable");
                }
                return admitted;
            }
            insert(connection, request, null, now, TrainingReadLeasePurpose.QUALIFICATION);
            return new ReadLease(request, null, TrainingDatasetReadState.PREPARING);
        });
    }

    private static SnapshotQualificationReceipt qualification(Connection connection, Key key) {
        try {
            return JdbcDatasetSnapshotPlanning.qualification(connection, key).orElseThrow(
                    () -> new IllegalStateException("Dataset has no immutable metadata qualification"));
        } catch (SQLException failure) {
            throw new IllegalStateException("Could not establish immutable Dataset qualification", failure);
        }
    }

    private static void requireQualificationShape(Version version, ReadRequest request, Instant now) {
        if (version.state() != TrainingDatasetState.PUBLISHING || version.pinState() != TrainingDatasetPinState.PINNED
                || version.snapshot().isPresent()
                    || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !request.columns().equals(version.definition().columns()) || !request.expiresAt().isAfter(now)
                || request.expiresAt().isAfter(version.definition().retentionUntil())) {
            throw new IllegalStateException("Qualification read differs from its live retained candidate");
        }
    }

    private static void requireOrdinaryQuerySlot(Connection connection, ReadRequest request) throws SQLException {
        // The actual execution anchor is already share-locked by requireOwner. Do not invert the
        // tenant/anchor retirement lock order; the ordinary bound slot and anchor retire atomically.
        try (var query = connection.prepareStatement("SELECT 1 FROM tenant_concurrency_queries "
                + "WHERE query_id=? AND tenant_id=? AND execution_bound")) {
            query.setString(1, request.readId());
            query.setString(2, request.key().id().tenantId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Qualification requires an execution-bound tenant slot");
                }
            }
        }
    }

    private void authorize(Connection connection, Key key, Intent intent) throws SQLException {
        authority.requireCurrent(connection, key.id().tenantId(), intent.principal(), intent.authorizationScope());
    }

    @Override
    public Optional<ReadLease> findQualification(String tenantId, String readId) {
        return transaction(dataSource, connection -> find(connection, tenantId, readId, false,
                TrainingReadLeasePurpose.QUALIFICATION));
    }

    @Override
    public boolean closeQualification(ReadRequest request, Instant now) {
        return transaction(dataSource, connection -> {
            require(connection, request.key(), true);
            var existing = find(connection, request.key().id().tenantId(), request.readId(), true,
                    TrainingReadLeasePurpose.QUALIFICATION);
            if (existing.isEmpty()) return false;
            var lease = existing.orElseThrow();
            requireExact(lease, request);
            if (lease.state() == TrainingDatasetReadState.PREPARING) {
                updateState(connection, request.key().id().tenantId(), request.readId(),
                        TrainingDatasetReadState.CLOSING, now, TrainingReadLeasePurpose.QUALIFICATION);
            }
            return true;
        });
    }

    @Override
    public boolean reconcileQualification(ReadRequest request, Instant now) {
        return reconcileSnapshot(request, now, TrainingReadLeasePurpose.QUALIFICATION);
    }

    private static void insert(Connection connection, ReadRequest request, String generation, Instant now,
            TrainingReadLeasePurpose purpose)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO training_dataset_read_leases (tenant_id,read_id,catalog_name,schema_name,
                    dataset_name,version,generation,read_strategy,manifest_sha256,principal,range_start,range_stop,
                    projection_json,worker_id,worker_incarnation,owner_id,owner_incarnation,owner_fence,
                    expires_at,created_at,updated_at,read_purpose,qualification_manifest_sha256,
                    derived_subject_sha256,derived_authorization_revision,derived_authorization_generation)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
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
            statement.setString(i++, request.strategy().name());
            statement.setString(i++, request.manifestSha256());
            statement.setString(i++, request.principal());
            statement.setObject(i++, request.start(), java.sql.Types.BIGINT);
            statement.setObject(i++, request.stop(), java.sql.Types.BIGINT);
            setColumns(statement, i++, request.columns());
            statement.setString(i++, request.workerId());
            statement.setString(i++, request.workerIncarnation());
            statement.setString(i++, request.ownerId());
            statement.setString(i++, request.ownerIncarnation());
            statement.setLong(i++, request.ownerFence());
            setInstant(statement, i++, request.expiresAt());
            setInstant(statement, i++, now);
            setInstant(statement, i++, now);
            statement.setString(i++, purpose.name());
            statement.setString(i++,
                    purpose == TrainingReadLeasePurpose.QUALIFICATION ? request.manifestSha256() : null);
            var binding = request.derivedReadBinding();
            statement.setString(i++,
                    binding.map(DatasetDerivedMediaAuthority.DerivedMediaReadIdentity::subjectSha256).orElse(null));
            statement.setObject(i++,
                    binding.map(DatasetDerivedMediaAuthority.DerivedMediaReadIdentity::revision).orElse(null),
                    java.sql.Types.BIGINT);
            statement.setObject(i,
                    binding.map(DatasetDerivedMediaAuthority.DerivedMediaReadIdentity::generation).orElse(null),
                    java.sql.Types.BIGINT);
            one(statement, "prepare read");
        }
    }

    Optional<ReadLease> find(String tenant, String readId) {
        return transaction(dataSource, connection -> find(connection, tenant, readId, false));
    }

    /** One bounded indexed query for data leases; observing state never counts as drain proof. */
    java.util.Map<ReadIdentity, ReadLease> findAll(List<ReadIdentity> identities) {
        var requested = List.copyOf(identities);
        if (requested.isEmpty()) return java.util.Map.of();
        if (requested.size() > TrainingDatasetLifecycleStore.MAX_READ_LOOKUPS
                || new java.util.HashSet<>(requested).size() != requested.size()) {
            throw new IllegalArgumentException("Invalid bounded Dataset read lookup");
        }
        String[] tenants = new String[requested.size()];
        String[] readIds = new String[requested.size()];
        for (int index = 0; index < requested.size(); index++) {
            tenants[index] = requested.get(index).tenantId();
            readIds[index] = requested.get(index).readId();
        }
        return transaction(dataSource, connection -> {
            var found = new java.util.HashMap<ReadIdentity, ReadLease>();
            try (var query = connection.prepareStatement("""
                    SELECT r.* FROM training_dataset_read_leases r
                    JOIN unnest(CAST(? AS varchar[]), CAST(? AS varchar[])) AS requested(tenant_id,read_id)
                    ON r.tenant_id=requested.tenant_id AND r.read_id=requested.read_id
                    WHERE r.read_purpose IN ('PUBLIC','MATERIALIZED_QUALIFICATION')
                    """)) {
                Array tenantArray = connection.createArrayOf("varchar", tenants);
                try {
                    Array readArray = connection.createArrayOf("varchar", readIds);
                    try {
                        query.setArray(1, tenantArray);
                        query.setArray(2, readArray);
                        collectReads(query, found);
                    } finally {
                        readArray.free();
                    }
                } finally {
                    tenantArray.free();
                }
            }
            return java.util.Map.copyOf(found);
        });
    }

    private static void collectReads(PreparedStatement query, java.util.Map<ReadIdentity, ReadLease> found)
            throws SQLException {
        try (var rows = query.executeQuery()) {
            while (rows.next()) {
                var lease = map(rows);
                var key = ReadIdentity.of(lease.request());
                if (found.putIfAbsent(key, lease) != null) {
                    throw new IllegalStateException("Duplicate durable Dataset read lookup");
                }
            }
        }
    }

    Optional<ReadLease> findByExecution(String readId) {
        return transaction(dataSource, connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT * FROM training_dataset_read_leases WHERE read_id=?"
                            + " AND read_purpose IN ('PUBLIC','MATERIALIZED_QUALIFICATION')")) {
                statement.setString(1, readId);
                try (var rows = statement.executeQuery()) {
                    return rows.next() ? Optional.of(map(rows)) : Optional.empty();
                }
            }
        });
    }

    ReadLease requireCurrentSnapshot(ReadRequest request, Instant now) {
        if (request.strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw new IllegalArgumentException("Original retained read proof requires a snapshot lease");
        }
        return transaction(dataSource, connection -> {
            if (request.derivedReadBinding().isPresent()) JdbcDatasetPagedMediaAuthorization.lock(connection);
            var intent = require(connection, request.key(), false).intent().orElseThrow();
            authorize(connection, request.key(), intent);
            requireOwner(connection, request);
            var version = JdbcTrainingDatasetLifecycleStore.requireShared(connection, request.key());
            requireIntent(version, intent);
            if (version.state() != TrainingDatasetState.PUBLISHED
                    || version.pinState() != TrainingDatasetPinState.PINNED
                    || !request.principal().equals(intent.principal())
                    || !request.expiresAt().isAfter(now) || !version.definition().retentionUntil().isAfter(now)
                    || !version.readManifestSha256().filter(request.manifestSha256()::equals).isPresent()
                    || !matchesReadShape(version, request)) {
                throw new IllegalStateException("Original snapshot read no longer has its live published owner");
            }
            requireDerivedMediaApproval(connection, request, now);
            var held = find(connection, request.key().id().tenantId(), request.readId(), false,
                    TrainingReadLeasePurpose.PUBLIC).orElseThrow();
            requireExact(held, request);
            if (held.state() != TrainingDatasetReadState.PREPARING
                    && held.state() != TrainingDatasetReadState.ACTIVE) {
                throw new IllegalStateException("Original admitted snapshot read is no longer current");
            }
            return held;
        });
    }

    /** Uses the same authorization lock and immutable intent as activation, before any lease write. */
    Optional<ReadLease> closeIfAuthorizationRevoked(ReadRequest request, Instant now) {
        return transaction(dataSource, connection -> {
            if (request.derivedReadBinding().isPresent()) JdbcDatasetPagedMediaAuthorization.lock(connection);
            var tenant = request.key().id().tenantId();
            var observed = find(connection, tenant, request.readId(), false, TrainingReadLeasePurpose.PUBLIC);
            if (observed.isEmpty()) return Optional.empty();
            requireExact(observed.orElseThrow(), request);
            if (observed.orElseThrow().state() != TrainingDatasetReadState.ACTIVE) return Optional.empty();

            var intent = require(connection, request.key(), false).intent().orElseThrow();
            if (!request.principal().equals(intent.principal())) {
                throw new IllegalStateException("Active Dataset read differs from its publication actor");
            }
            try {
                authorize(connection, request.key(), intent);
                requireDerivedMediaApproval(connection, request, now, true);
                return Optional.empty();
            } catch (org.pangrova.security.api.exception.AuthorizationDeniedException revoked) {
                // A definitive policy denial is not an IO/transaction failure. Leave a durable close
                // intent under the version/lease lock even if Coordinator cancellation later fails.
                var current = require(connection, request.key(), true);
                requireIntent(current, intent);
                var lease = find(connection, tenant, request.readId(), true,
                        TrainingReadLeasePurpose.PUBLIC).orElseThrow();
                requireExact(lease, request);
                if (lease.state() != TrainingDatasetReadState.ACTIVE) return Optional.empty();
                updateState(connection, tenant, request.readId(), TrainingDatasetReadState.CLOSING,
                        now, TrainingReadLeasePurpose.PUBLIC);
                return Optional.of(new ReadLease(request, lease.generation(), TrainingDatasetReadState.CLOSING));
            }
        });
    }

    boolean activate(ReadRequest request, Instant now) {
        return transaction(dataSource, connection -> {
            if (request.derivedReadBinding().isPresent()) JdbcDatasetPagedMediaAuthorization.lock(connection);
            var intent = require(connection, request.key(), false).intent().orElseThrow();
            authority.requireCurrent(connection, request.key().id().tenantId(), intent.principal(),
                    intent.authorizationScope());
            requireOwner(connection, request);
            var version = require(connection, request.key(), true);
            requireIntent(version, intent);
            if (version.state() != TrainingDatasetState.PUBLISHED || !request.expiresAt().isAfter(now)
                    || !version.definition().retentionUntil().isAfter(now)) {
                return false;
            }
            requireDerivedMediaApproval(connection, request, now);
            var lease = find(connection, request.key().id().tenantId(), request.readId(), true).orElseThrow();
            requireExact(lease, request);
            if (lease.state() == TrainingDatasetReadState.ACTIVE) {
                return true;
            }
            if (lease.state() != TrainingDatasetReadState.PREPARING) {
                return false;
            }
            updateState(connection, request.key().id().tenantId(), request.readId(), TrainingDatasetReadState.ACTIVE,
                now);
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
            if (lease.state() == TrainingDatasetReadState.PREPARING
                || lease.state() == TrainingDatasetReadState.ACTIVE) {
                updateState(connection, tenant, readId, TrainingDatasetReadState.CLOSING, now);
                return Optional.of(new ReadLease(lease.request(), lease.generation(),
                    TrainingDatasetReadState.CLOSING));
            }
            return Optional.of(lease);
        });
    }

    boolean drained(ReadRequest request, Instant now) {
        if (request.strategy() != TrainingDatasetReadStrategy.MATERIALIZED) {
            throw new IllegalArgumentException("Snapshot read requires whole-query retirement, not a single task");
        }
        return transaction(dataSource, connection -> {
            require(connection, request.key(), true);
            var existing = find(connection, request.key().id().tenantId(), request.readId(), true);
            if (existing.isEmpty()) {
                return false;
            }
            var lease = existing.orElseThrow();
            requireExact(lease, request);
            if (lease.state() == TrainingDatasetReadState.DRAINED) {
                return true;
            }
            updateState(connection, request.key().id().tenantId(), request.readId(), TrainingDatasetReadState.DRAINED,
                now);
            return true;
        });
    }

    /** Bounded discovery; each actual close uses the normal version -> read lock order. */
    List<ReadIdentity> requestExpired(int limit, Instant now) {
        if (limit < 1 || limit > TrainingDatasetLifecycleStore.MAX_READ_LOOKUPS) {
            throw new IllegalArgumentException("Invalid Dataset expired read batch");
        }
        Objects.requireNonNull(now, "Dataset read expiry instant");
        var candidates = transaction(dataSource, connection -> {
            var pending = new ArrayList<ReadRequest>();
            try (var query = connection.prepareStatement("""
                    SELECT * FROM training_dataset_read_leases
                    WHERE read_purpose IN ('PUBLIC','MATERIALIZED_QUALIFICATION')
                        AND state IN ('PREPARING','ACTIVE') AND expires_at<=?
                    ORDER BY expires_at,read_id LIMIT ?
                    """)) {
                setInstant(query, 1, now);
                query.setInt(2, limit);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) pending.add(map(rows).request());
                }
            }
            return List.copyOf(pending);
        });
        var closing = new ArrayList<ReadIdentity>();
        RuntimeException firstFailure = null;
        for (var candidate : candidates) {
            try {
                if (closeExpired(candidate, now)) closing.add(ReadIdentity.of(candidate));
            } catch (RuntimeException failure) {
                if (firstFailure == null) {
                    firstFailure = failure;
                } else if (firstFailure != failure) {
                    firstFailure.addSuppressed(failure);
                }
            }
        }
        if (firstFailure != null) throw firstFailure;
        return List.copyOf(closing);
    }

    // This condition and C-collated key are shared by the V299 partial covering index.
    private static final String CLOSING_DATA_READS = """
            SELECT tenant_id,read_id FROM training_dataset_read_leases
            WHERE read_purpose IN ('PUBLIC','MATERIALIZED_QUALIFICATION') AND state='CLOSING'
            """;
    private static final String CLOSING_READ_KEY = "(tenant_id COLLATE \"C\",read_id COLLATE \"C\")";
    private static final String CLOSING_READ_WINDOW = CLOSING_DATA_READS
            + " AND " + CLOSING_READ_KEY + " <= (?,?)";
    private static final String CLOSING_READ_ORDER =
            " ORDER BY tenant_id COLLATE \"C\",read_id COLLATE \"C\" LIMIT ?";
    private static final String FIRST_CLOSING_READS = CLOSING_READ_WINDOW + CLOSING_READ_ORDER;
    private static final String NEXT_CLOSING_READS = CLOSING_READ_WINDOW
            + " AND " + CLOSING_READ_KEY + " > (?,?)" + CLOSING_READ_ORDER;

    ClosingReadPage closingDataReads(Optional<ClosingReadCursor> after, int limit) {
        Objects.requireNonNull(after, "Dataset closing read cursor");
        if (limit < 1 || limit > TrainingDatasetLifecycleStore.MAX_READ_LOOKUPS) {
            throw new IllegalArgumentException("Invalid Dataset closing read batch");
        }
        return transaction(dataSource, connection -> {
            var upper = after.map(ClosingReadCursor::through);
            if (upper.isEmpty()) upper = closingReadSweepEnd(connection);
            if (upper.isEmpty()) return new ClosingReadPage(List.of(), Optional.empty());
            var through = upper.orElseThrow();
            var identities = closingReadWindow(connection, after.map(ClosingReadCursor::after), through, limit);
            var next = identities.size() == limit && !identities.get(identities.size() - 1).equals(through)
                    ? Optional.of(new ClosingReadCursor(identities.get(identities.size() - 1), through))
                    : Optional.<ClosingReadCursor>empty();
            return new ClosingReadPage(identities, next);
        });
    }

    private static Optional<ReadIdentity> closingReadSweepEnd(Connection connection) throws SQLException {
        try (var query = connection.prepareStatement(CLOSING_DATA_READS
                + " ORDER BY tenant_id COLLATE \"C\" DESC,read_id COLLATE \"C\" DESC LIMIT 1");
                var rows = query.executeQuery()) {
            return rows.next() ? Optional.of(new ReadIdentity(rows.getString(1), rows.getString(2)))
                    : Optional.empty();
        }
    }

    private static List<ReadIdentity> closingReadWindow(Connection connection, Optional<ReadIdentity> after,
            ReadIdentity through, int limit) throws SQLException {
        var identities = new ArrayList<ReadIdentity>(limit);
        try (var query = after.isPresent()
                ? connection.prepareStatement(NEXT_CLOSING_READS)
                : connection.prepareStatement(FIRST_CLOSING_READS)) {
            int index = 1;
            query.setString(index++, through.tenantId());
            query.setString(index++, through.readId());
            if (after.isPresent()) {
                query.setString(index++, after.orElseThrow().tenantId());
                query.setString(index++, after.orElseThrow().readId());
            }
            query.setInt(index, limit);
            try (var rows = query.executeQuery()) {
                while (rows.next()) identities.add(new ReadIdentity(rows.getString(1), rows.getString(2)));
            }
        }
        return List.copyOf(identities);
    }

    private boolean closeExpired(ReadRequest request, Instant now) {
        return transaction(dataSource, connection -> {
            require(connection, request.key(), true);
            String tenant = request.key().id().tenantId();
            var existing = find(connection, tenant, request.readId(), true);
            if (existing.isEmpty()) return false;
            var lease = existing.orElseThrow();
            requireExact(lease, request);
            if (lease.request().expiresAt().isAfter(now)
                    || (lease.state() != TrainingDatasetReadState.PREPARING
                        && lease.state() != TrainingDatasetReadState.ACTIVE)) {
                return false;
            }
            updateState(connection, tenant, request.readId(), TrainingDatasetReadState.CLOSING, now);
            return true;
        });
    }

    /** Same durable ordinary query-retirement predicate as JdbcExecutionAnchorStore. */
    private static final String QUERY_RETIRED = """
            AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=r.read_id)
            AND NOT EXISTS (SELECT 1 FROM tenant_concurrency_queries q
                WHERE q.query_id=r.read_id AND q.execution_bound)
            """;

    boolean reconcileSnapshot(ReadRequest request, Instant now) {
        return reconcileSnapshot(request, now, TrainingReadLeasePurpose.PUBLIC);
    }

    private boolean reconcileSnapshot(ReadRequest request, Instant now, TrainingReadLeasePurpose purpose) {
        if (request.strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw new IllegalArgumentException("Only a snapshot read uses ordinary query retirement");
        }
        return transaction(dataSource, connection -> {
            require(connection, request.key(), true);
            var existing = find(connection, request.key().id().tenantId(), request.readId(), true, purpose);
            if (existing.isEmpty()) return false;
            requireExact(existing.orElseThrow(), request);
            if (existing.orElseThrow().state() == TrainingDatasetReadState.DRAINED) return true;
            try (var statement = connection.prepareStatement("""
                    UPDATE training_dataset_read_leases r SET state='DRAINED',updated_at=?,drained_at=?
                    WHERE tenant_id=? AND read_id=? AND read_purpose=? AND read_strategy='SNAPSHOT'
                        AND state<>'DRAINED'
                    """ + QUERY_RETIRED)) {
                setInstant(statement, 1, now);
                setInstant(statement, 2, now);
                statement.setString(3, request.key().id().tenantId());
                statement.setString(4, request.readId());
                statement.setString(5, purpose.name());
                return statement.executeUpdate() == 1;
            }
        });
    }

    /**
     * Candidate discovery takes no read-row locks: each transition reuses the
     * established version-row -> exact read-row lock order and repeats the
     * durable ordinary-query retirement predicate. Multiple coordinators may
     * discover the same candidate; identical drain is idempotent.
     */
    int reconcileRetiredSnapshots(int limit, Instant now) {
        if (limit < 1 || limit > MAX_RECOVERY_READS) {
            throw new IllegalArgumentException("Invalid snapshot read recovery batch");
        }
        Objects.requireNonNull(now, "snapshot read recovery instant");
        var candidates = transaction(dataSource, connection -> {
            var pending = new ArrayList<ReadRequest>();
            try (var statement = connection.prepareStatement("""
                    SELECT r.* FROM training_dataset_read_leases r
                    JOIN training_dataset_lifecycle d
                    ON (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)=
                        (d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version)
                    WHERE r.read_purpose='PUBLIC' AND r.read_strategy='SNAPSHOT' AND r.state<>'DRAINED'
                    AND
                    """ + JdbcTrainingDatasetLifecycleStore.HAS_PRIMARY_HOLD + QUERY_RETIRED
                    + " ORDER BY r.updated_at,r.read_id LIMIT ?")) {
                statement.setInt(1, limit);
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) pending.add(map(rows).request());
                }
            }
            return List.copyOf(pending);
        });
        int reconciled = 0;
        RuntimeException firstFailure = null;
        for (var request : candidates) {
            try {
                if (reconcileSnapshot(request, now)) reconciled++;
            } catch (RuntimeException failure) {
                // Each candidate has its own transaction. Preserve the failed receipt for
                // retry, but do not abandon later independent retired reads in this sweep.
                if (firstFailure == null) {
                    firstFailure = failure;
                } else if (firstFailure != failure) {
                    firstFailure.addSuppressed(failure);
                }
            }
        }
        if (firstFailure != null) throw firstFailure;
        return reconciled;
    }

    /** Caller owns the exact version-row lock; admission cannot race retirement. */
    static void reconcileSnapshotVersion(Connection connection, Key key, Instant now) throws SQLException {
        reconcileSnapshotVersion(connection, key, now, TrainingReadLeasePurpose.PUBLIC);
    }

    static void reconcileQualificationVersion(Connection connection, Key key, Instant now) throws SQLException {
        reconcileSnapshotVersion(connection, key, now, TrainingReadLeasePurpose.QUALIFICATION);
    }

    private static void reconcileSnapshotVersion(Connection connection, Key key, Instant now, TrainingReadLeasePurpose
            purpose)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                UPDATE training_dataset_read_leases r SET state='DRAINED',updated_at=?,drained_at=?
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                    AND read_purpose=? AND read_strategy='SNAPSHOT' AND state<>'DRAINED'
                """ + QUERY_RETIRED)) {
            setInstant(statement, 1, now);
            setInstant(statement, 2, now);
            statement.setString(JdbcTrainingDatasetLifecycleStore.bindKey(statement, key, 3), purpose.name());
            statement.executeUpdate();
        }
    }

    private static void updateState(Connection connection, String tenant, String readId, TrainingDatasetReadState
            state, Instant now)
            throws SQLException {
        updateState(connection, tenant, readId, state, now, null);
    }

    private static void updateState(Connection connection, String tenant, String readId,
            TrainingDatasetReadState state, Instant now, TrainingReadLeasePurpose purpose) throws SQLException {
        try (var statement = purpose == null
                ? connection.prepareStatement("UPDATE training_dataset_read_leases SET state=?,"
                        + "updated_at=?,drained_at=?" + WHERE_DATA_READ)
                : connection.prepareStatement("UPDATE training_dataset_read_leases SET state=?,"
                        + "updated_at=?,drained_at=?" + WHERE_READ)) {
            statement.setString(1, state.name());
            setInstant(statement, 2, now);
            setNullableInstant(statement, 3, state == TrainingDatasetReadState.DRAINED ? now : null);
            statement.setString(4, tenant);
            statement.setString(5, readId);
            if (purpose != null) statement.setString(6, purpose.name());
            one(statement, "update read state");
        }
    }

    private static Optional<ReadLease> find(Connection connection, String tenant, String readId, boolean lock)
            throws SQLException {
        return find(connection, tenant, readId, lock, null);
    }

    private static Optional<ReadLease> find(Connection connection, String tenant, String readId, boolean lock,
            TrainingReadLeasePurpose purpose) throws SQLException {
        try (var statement = prepareFind(connection, lock, purpose)) {
            statement.setString(1, tenant);
            statement.setString(2, readId);
            if (purpose != null) statement.setString(3, purpose.name());
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(map(rows)) : Optional.empty();
            }
        }
    }

    private static PreparedStatement prepareFind(Connection connection, boolean lock, TrainingReadLeasePurpose purpose)
            throws SQLException {
        if (purpose == null) {
            return lock
                    ? connection.prepareStatement("SELECT * FROM training_dataset_read_leases"
                            + WHERE_DATA_READ + " FOR UPDATE")
                    : connection.prepareStatement("SELECT * FROM training_dataset_read_leases" + WHERE_DATA_READ);
        }
        return lock
                ? connection.prepareStatement("SELECT * FROM training_dataset_read_leases" + WHERE_READ + " FOR UPDATE")
                : connection.prepareStatement("SELECT * FROM training_dataset_read_leases" + WHERE_READ);
    }

    private static ReadLease map(ResultSet row) throws SQLException {
        var key = new Key(new TrainingDatasetId(row.getString("tenant_id"), row.getString("catalog_name"),
                row.getString("schema_name"), row.getString("dataset_name")), row.getLong("version"));
        var digest = row.getString("derived_subject_sha256");
        var binding = digest == null ? Optional.<DatasetDerivedMediaAuthority.DerivedMediaReadIdentity>empty()
                : Optional.of(new DatasetDerivedMediaAuthority.DerivedMediaReadIdentity(digest,
                        row.getLong("derived_authorization_revision"),
                        row.getLong("derived_authorization_generation")));
        var request = new ReadRequest(key, row.getString("manifest_sha256"), row.getString("principal"),
                row.getString("read_id"), row.getObject("range_start", Long.class),
                row.getObject("range_stop", Long.class),
                columns(row, "projection_json"), row.getString("worker_id"), row.getString("worker_incarnation"),
                row.getString("owner_id"), row.getString("owner_incarnation"), row.getLong("owner_fence"),
                getInstant(row, "expires_at"),
                TrainingDatasetReadStrategy.valueOf(row.getString("read_strategy")), binding);
        return new ReadLease(request, row.getString("generation"),
                TrainingDatasetReadState.valueOf(row.getString("state")));
    }

    private org.pangrova.execution.api.ownership.ExecutionAnchor requireOwner(Connection connection,
            ReadRequest request) throws SQLException {
        return executionFence.requireCurrent(connection, request.readId(), request.ownerId(),
                request.ownerIncarnation(), request.ownerFence());
    }

    private static void requireExact(ReadLease lease, ReadRequest expected) {
        var canonical = new ReadRequest(expected.key(), expected.manifestSha256(), expected.principal(),
                expected.readId(), expected.start(), expected.stop(), expected.columns(), expected.workerId(),
                expected.workerIncarnation(), expected.ownerId(), expected.ownerIncarnation(),
                expected.ownerFence(), canonicalInstant(expected.expiresAt()), expected.strategy(),
                expected.derivedReadBinding());
        if (!lease.request().equals(canonical)) {
            throw new IllegalStateException("Stale or different Training Dataset read owner");
        }
    }
}
