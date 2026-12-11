package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** Reopens immutable Iceberg membership inside the host's authorized read transaction. */
@Internal
public final class JdbcIcebergRetainedSnapshots {
    private JdbcIcebergRetainedSnapshots() {}

    record Selection(SourceCatalogDeclaration declaration, IcebergCatalogPublication.Retained retained) {
        RetainedIcebergSnapshot forRead() { return retained.forRead(declaration); }
    }

    static Optional<RetainedIcebergSnapshot> select(Connection c, SourceCatalogDeployment deployment,
            SourceTableKey key, OptionalLong selected) throws SQLException {
        return selectRetained(c, deployment, key, selected).map(Selection::forRead);
    }

    record ReferenceSelection(SourceCatalogDeclaration declaration, IcebergCompactionAdmission.ParentReference parent,
            JdbcIcebergCatalogPublication.Accepted accepted) {}

    static Optional<Selection> selectRetained(Connection c, SourceCatalogDeployment deployment,
            SourceTableKey key, OptionalLong selected) throws SQLException {
        var reference = selectParent(c, deployment, key, selected);
        if (reference.isEmpty()) return Optional.empty();
        var original = reference.orElseThrow();
        return Optional.of(new Selection(original.declaration(), materialize(c, original)));
    }

    /**
     * The exact current or original historical accepted parent for an already admitted SDK write.
     * Only its one verified metadata member is projected; no complete table inventory is returned.
     */
    static Optional<JdbcIcebergOriginalWriteReads.Prepared> originalWriteParent(
            Connection c, SourceCatalogDeployment deployment, SourceTableKey key, OptionalLong snapshot)
            throws SQLException {
        if (snapshot.isPresent() && snapshot.getAsLong() == -1) {
            return JdbcIcebergInitialSeedReads.historical(c, deployment, key)
                    .map(JdbcIcebergInitialSeedReads.Seed::prepared);
        }
        var selected = selectParent(c, deployment, key, snapshot);
        if (selected.isPresent()) return Optional.of(originalWriteParent(c, selected.orElseThrow()));
        return snapshot.isEmpty()
                ? JdbcIcebergInitialSeedReads.current(c, deployment, key)
                        .map(JdbcIcebergInitialSeedReads.Seed::prepared)
                : Optional.empty();
    }

    private static JdbcIcebergOriginalWriteReads.Prepared originalWriteParent(
            Connection c, ReferenceSelection reference) throws SQLException {
        var parent = reference.parent();
        var plan = parent.plan();
        var metadata = JdbcIcebergCatalogPublication.projectRetained(c, plan, reference.accepted(),
                List.of(new CatalogObjectMembership.Required(parent.metadataUri(), -1))).get(parent.metadataUri());
        var revision = new org.pangrova.common.file.ExactObjectRevision(plan.provider(),
                metadata.namespaceId(), java.net.URI.create(metadata.uri()).getRawPath().substring(1),
                metadata.version(), metadata.bytes());
        var identity = new RetainedIcebergSnapshot.Identity(plan.tableUuid(), plan.scope().tableRoot(),
                parent.metadataUri(), parent.snapshot(), parent.sequence(), parent.digest());
        var exact = new CatalogObjectMembership.ExactReceipt(metadata.uri(), revision, metadata.sha256());
        return new JdbcIcebergOriginalWriteReads.Prepared(reference.declaration(), plan.controlTableId(),
                new org.pangrova.protocol.catalog.IcebergOriginalWriteParent(identity, exact));
    }

    private static org.pangrova.protocol.catalog.IcebergCdcReadParent cdcParent(
            Connection c, org.pangrova.protocol.catalog.IcebergCdcIssuedWrite allocation,
            ReferenceSelection selected) throws SQLException {
        var prepared = originalWriteParent(c, selected);
        prepared.parent().requireAllocation(allocation.original());
        return new org.pangrova.protocol.catalog.IcebergCdcReadParent(prepared.parent(),
                Math.toIntExact(selected.accepted().count()));
    }

    private static ReferenceSelection cdcSelection(Connection c,
            org.pangrova.protocol.catalog.IcebergCdcIssuedWrite allocation) throws SQLException {
        var original = allocation.original();
        var key = new SourceTableKey(original.tenant(), new SchemaTableName(original.schema(), original.table()));
        return selectParent(c, original.deployment(), key, OptionalLong.empty()).orElseThrow(
                () -> new IllegalStateException("Original Iceberg CDC accepted parent is unavailable"));
    }

    static org.pangrova.protocol.catalog.IcebergCdcReadParent originalCdcParent(Connection c,
            org.pangrova.protocol.catalog.IcebergCdcIssuedWrite allocation) throws SQLException {
        return cdcParent(c, allocation, cdcSelection(c, allocation));
    }

    /** Only the fixed original canonical order from the accepted catalog owner, never a requested path. */
    static org.pangrova.protocol.catalog.IcebergCdcReadParent.Page originalCdcMembers(Connection c,
            org.pangrova.protocol.catalog.IcebergCdcIssuedWrite allocation, String parentDigest,
            int start, int limit) throws SQLException {
        var selected = cdcSelection(c, allocation);
        var parent = cdcParent(c, allocation, selected);
        if (!Sha256Digests.equalSha256(parentDigest, parent.digest()) || start < 0
                || start >= parent.memberCount() || limit <= 0
                || limit > org.pangrova.protocol.catalog.IcebergCdcReadParent.PAGE_MEMBERS) {
            throw new IllegalArgumentException("Original Iceberg CDC ordinal page differs from its accepted parent");
        }
        var exact = new ArrayList<CatalogObjectMembership.Required>();
        try (var query = c.prepareStatement("""
                SELECT s.uri FROM iceberg_catalog_publication_members m
                JOIN write_commit_reserved_objects s ON s.reservation=m.reservation
                WHERE m.fingerprint=? ORDER BY convert_to(s.uri,'UTF8') LIMIT ? OFFSET ?
                """)) {
            query.setString(1, selected.accepted().fingerprint());
            query.setInt(2, limit);
            query.setInt(3, start);
            try (var rows = query.executeQuery()) {
                while (rows.next()) exact.add(new CatalogObjectMembership.Required(rows.getString(1), -1));
            }
        }
        if (exact.size() != Math.min(limit, parent.memberCount() - start)) {
            throw new IllegalStateException("Original Iceberg CDC member page is incomplete");
        }
        var receipts = JdbcIcebergCatalogPublication.projectRetained(c, selected.parent().plan(),
                selected.accepted(), exact);
        return new org.pangrova.protocol.catalog.IcebergCdcReadParent.Page(start, parent.memberCount(),
                exact.stream().map(member -> receipts.get(member.uri())).toList());
    }

    /** Header-only existing accepted owner path; independently checks the original metadata member. */
    static Optional<ReferenceSelection> selectReference(Connection c, SourceCatalogDeployment deployment,
            SourceTableKey key) throws SQLException {
        var selected = selectParent(c, deployment, key, OptionalLong.empty());
        if (selected.isPresent()) {
            var reference = selected.orElseThrow();
            var parent = reference.parent();
            JdbcIcebergCatalogPublication.projectRetained(c, parent.plan(), reference.accepted(),
                    List.of(new CatalogObjectMembership.Required(parent.metadataUri(), -1)));
        }
        return selected;
    }

    private static Optional<ReferenceSelection> selectParent(Connection c, SourceCatalogDeployment deployment,
            SourceTableKey key, OptionalLong selected) throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, deployment);
        if (!"iceberg".equals(declaration.provider())) {
            throw new IllegalArgumentException("Expected Iceberg deployment");
        }
        // Legacy catalogs may use a different database or a different SDK schema. Probe only the
        // local publication tables until the exact managed table has an accepted publication here.
        UUID controlTable;
        UUID tableUuid;
        try (var find = c.prepareStatement("""
                SELECT t.table_id, t.format_table_uuid
                FROM table_control_name_reservation n JOIN table_control_registry t ON t.table_id=n.table_id
                WHERE n.catalog_name=? AND n.schema_name=? AND n.table_name=?
                  AND t.catalog_incarnation_id=? AND t.catalog_revision=?
                  AND EXISTS (SELECT 1 FROM iceberg_catalog_publications a
                    JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot
                    WHERE s.control_table_id=t.table_id)
                FOR SHARE OF t,n
                """)) {
            find.setString(1, deployment.catalog());
            find.setString(2, key.table().schema());
            find.setString(3, key.table().table());
            find.setString(4, deployment.incarnation());
            find.setLong(5, deployment.revision());
            try (var rows = find.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                controlTable = rows.getObject(1, UUID.class);
                tableUuid = UUID.fromString(rows.getString(2));
                if (rows.next()) throw new IllegalStateException("Ambiguous Iceberg control table");
            }
        }
        JdbcIcebergCatalogPublication.sameCatalog(c, declaration);
        long head;
        try (var read = c.prepareStatement("""
                SELECT a.snapshot_id FROM iceberg_tables t
                JOIN write_commit_reserved_objects s ON s.uri=t.metadata_location AND s.control_table_id=?
                JOIN iceberg_catalog_publications a ON a.metadata_slot=s.reservation
                WHERE t.catalog_name=? AND t.table_namespace=? AND t.table_name=?
                  AND (t.iceberg_type='TABLE' OR t.iceberg_type IS NULL)
                FOR SHARE OF t
                """)) {
            read.setObject(1, controlTable);
            read.setString(2, deployment.catalog());
            read.setString(3, key.table().schema());
            read.setString(4, key.table().table());
            try (var rows = read.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Iceberg JDBC pointer has no accepted publication");
                head = rows.getLong(1);
                if (rows.next()) throw new IllegalStateException("Ambiguous Iceberg JDBC pointer");
            }
        }
        return Optional.of(loadReference(c, declaration, key.tenant(), controlTable, tableUuid, selected.orElse(head)));
    }

    /**
     * Existing host-internal admission only, after the trusted official SDK decoder has verified
     * the original canonical group. No arbitrary Worker/client path API is supplied here.
     * This first projection avoids rescanning the original retained inventory for each group.
     */
    static Map<String, CatalogObjectMembership.Receipt> projectCompactionGroup(Connection c,
            IcebergCompactionAdmission.RecordedReference recorded, CompactionStageRequest request,
            ExecutionAnchor owner, List<CatalogObjectMembership.Required> sdkGroup) throws SQLException {
        var parent = recorded.admission().parent();
        var current = requireCompactionStageCurrent(c, recorded, request, owner);
        var exact = exactGroupMembers(parent, request, sdkGroup);
        return JdbcIcebergCatalogPublication.projectRetained(c, parent.plan(), current.accepted(), exact);
    }

    record AcceptedParent(SourceCatalogDeclaration declaration, JdbcIcebergCatalogPublication.Accepted accepted) {}

    /** Reopens the same actual V249 issuance, original run and accepted parent on every physical operation. */
    static AcceptedParent requireCompactionStageCurrent(Connection c,
            IcebergCompactionAdmission.RecordedReference recorded, CompactionStageRequest request,
            ExecutionAnchor owner) throws SQLException {
        var admission = recorded.admission();
        var parent = admission.parent();
        var original = parent.plan();
        var plan = request.attempt().plan();
        if (c.getAutoCommit() || !request.deployment().equals(original.deployment())
                || !request.key().equals(new SourceTableKey(original.tenant(),
                        new SchemaTableName(original.schema(), original.table())))
                || !request.principal().equals(admission.principal()) || !plan.run().equals(admission.run())
                || !"ICEBERG".equals(plan.table().format())
                || !original.tableUuid().toString().equals(plan.table().formatTableUuid())
                || !original.scope().tableRoot().equals(plan.table().location())) {
            throw new IllegalArgumentException("Iceberg projected group differs from its original recorded admission");
        }
        JdbcCatalogWriteGuard.requireCatalog(c, request.key().tenant(), request.deployment());
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, request.deployment());
        request.requireDeployment(declaration);
        JdbcCatalogMaintenanceFence.requireWorkerCurrent(c, request.deployment(), request.key(),
                request.principal(), plan, owner);
        JdbcIcebergCompactionAdmissions.requireRecorded(c, recorded);
        JdbcMaintenanceObjectSlots.requireOriginalIssuance(c, request);
        return new AcceptedParent(declaration, requireAcceptedParent(c, declaration, parent));
    }

    record StageSelection(IcebergCompactionAdmission.RecordedReference original,
            SourceCatalogDeclaration declaration, CatalogObjectMembership.Receipt metadata) {}

    /** One exact original metadata point; no stage-member inventory or new admission is materialized. */
    static StageSelection openCompactionStage(Connection c, SourceCatalogDeployment deployment,
            CompactionStageRequest request, ExecutionAnchor owner) throws SQLException {
        if (!deployment.equals(request.deployment())) {
            throw new IllegalArgumentException("Iceberg stage belongs to another catalog deployment");
        }
        var selected = selectParent(c, deployment, request.key(), OptionalLong.empty()).orElseThrow();
        var admission = new IcebergCompactionAdmission.Reference(request.principal(), request.attempt().plan().run(),
                selected.parent());
        var recorded = JdbcIcebergCompactionAdmissions.reopen(c, admission);
        var current = requireCompactionStageCurrent(c, recorded, request, owner);
        var metadataUri = selected.parent().metadataUri();
        var metadata = JdbcIcebergCatalogPublication.projectRetained(c, selected.parent().plan(),
                current.accepted(), List.of(new CatalogObjectMembership.Required(metadataUri, -1))).get(metadataUri);
        return new StageSelection(recorded, current.declaration(), metadata);
    }

    /** Original run-level planning is before V249 group issuance; Java host remains the existing authority. */
    static AcceptedParent requirePlanningCurrent(Connection c, SourceCatalogDeployment deployment,
            IcebergCompactionAdmission.RecordedReference recorded, CompactionPlanningRequest request,
            ExecutionAnchor owner) throws SQLException {
        var admission = recorded.admission();
        var parent = admission.parent();
        var original = parent.plan();
        var key = new SourceTableKey(original.tenant(), new SchemaTableName(original.schema(), original.table()));
        if (c.getAutoCommit() || !deployment.equals(original.deployment()) || !request.key().equals(key)
                || !request.run().equals(admission.run())
                || !request.principal().equals(admission.principal())
                || !"ICEBERG".equals(request.table().format())
                || !original.tableUuid().toString().equals(request.table().formatTableUuid())
                || !original.scope().tableRoot().equals(request.table().location())) {
            throw new IllegalArgumentException("Iceberg planning differs from its original recorded admission");
        }
        JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, deployment);
        if (!"iceberg".equals(declaration.provider()) || !request.matchesDeployment(declaration)) {
            throw new IllegalStateException("Iceberg planning differs from the original catalog configuration");
        }
        JdbcCatalogMaintenanceFence.requirePlanningCurrent(c, deployment, request, owner);
        JdbcIcebergCompactionAdmissions.requireRecorded(c, recorded);
        return new AcceptedParent(declaration, requireAcceptedParent(c, declaration, parent));
    }

    /** The official SDK metadata FileIO may request only exact original retained metadata members. */
    static CatalogObjectMembership.Receipt planningMetadata(Connection c, SourceCatalogDeployment deployment,
            IcebergCompactionAdmission.RecordedReference recorded, CompactionPlanningRequest request,
            ExecutionAnchor owner, String uri) throws SQLException {
        var parent = recorded.admission().parent();
        var scope = parent.plan().scope();
        String canonical = StorageObjectScope.object(java.net.URI.create(scope.tableRoot()).getScheme(),
                scope.tableRoot(), uri);
        if (!canonical.startsWith(scope.tableRoot() + "/metadata/")) {
            throw new IllegalArgumentException("Iceberg planning may only read original retained metadata");
        }
        var access = requirePlanningCurrent(c, deployment, recorded, request, owner);
        return JdbcIcebergCatalogPublication.projectRetained(c, parent.plan(), access.accepted(),
                List.of(new CatalogObjectMembership.Required(canonical, -1))).get(canonical);
    }

    private static JdbcIcebergCatalogPublication.Accepted requireAcceptedParent(Connection c,
            SourceCatalogDeclaration declaration, IcebergCompactionAdmission.ParentReference parent)
            throws SQLException {
        var original = parent.plan();
        JdbcIcebergCatalogPublication.sameCatalog(c, declaration);
        JdbcIcebergCatalogPublication.requireProjectedParentPointer(c, original, parent.metadataUri());
        var accepted = JdbcIcebergCatalogPublication.accepted(c, original.fingerprint());
        if (accepted == null || accepted.snapshot() != parent.snapshot() || accepted.sequence() != parent.sequence()
                || !accepted.uri().equals(parent.metadataUri()) || accepted.count() != parent.memberCount()
                || !Sha256Digests.equalSha256(accepted.membershipDigest(), parent.digest())) {
            throw new IllegalStateException("Original accepted Iceberg parent differs on projection");
        }
        return accepted;
    }

    private static List<CatalogObjectMembership.Required> exactGroupMembers(
            IcebergCompactionAdmission.ParentReference parent, CompactionStageRequest request,
            List<CatalogObjectMembership.Required> sdkGroup) {
        var group = request.attempt().group();
        if (sdkGroup.size() != group.inputFiles()) {
            throw new IllegalArgumentException("Iceberg SDK projection differs from its original group count");
        }
        var seen = new HashSet<String>();
        long bytes = 0;
        var exact = new ArrayList<CatalogObjectMembership.Required>(sdkGroup.size() + 1);
        for (var input : sdkGroup) {
            if (input.expectedBytes() <= 0 || input.uri().equals(parent.metadataUri()) || !seen.add(input.uri())) {
                throw new IllegalArgumentException("Invalid original Iceberg SDK group member");
            }
            bytes = Math.addExact(bytes, input.expectedBytes());
            exact.add(input);
        }
        if (bytes != group.inputBytes()) {
            throw new IllegalArgumentException("Iceberg SDK projection differs from its original group bytes");
        }
        exact.add(new CatalogObjectMembership.Required(parent.metadataUri(), -1));
        return List.copyOf(exact);
    }

    static boolean lockForRewrite(Connection c, SourceCatalogDeployment deployment, SourceTableKey key)
            throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
        return tableEnrollment(c, deployment, key.table(), true);
    }

    /** Denial-only classification for host-owned, already-authorized connector lifecycle operations. */
    static boolean isEnrolled(Connection c, SourceCatalogDeployment deployment, SchemaTableName table,
            boolean lockForMutation) throws SQLException {
        try (var catalog = c.prepareStatement("""
                SELECT 1 FROM catalog_definitions
                WHERE name=? AND incarnation_id=? AND revision=? AND state='ACTIVE' AND provider='iceberg'
                FOR SHARE
                """)) {
            catalog.setString(1, deployment.catalog());
            catalog.setString(2, deployment.incarnation());
            catalog.setLong(3, deployment.revision());
            try (var rows = catalog.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Iceberg catalog deployment is no longer current");
            }
        }
        return tableEnrollment(c, deployment, table, lockForMutation);
    }

    private static boolean tableEnrollment(Connection c, SourceCatalogDeployment deployment, SchemaTableName table,
            boolean lockForMutation) throws SQLException {
        UUID controlTable;
        // Acceptance locks the same physical control row FOR SHARE until its publication commits.
        try (var lock = c.prepareStatement("""
                SELECT t.table_id FROM table_control_name_reservation n
                JOIN table_control_registry t ON t.table_id=n.table_id
                WHERE n.catalog_name=? AND n.schema_name=? AND n.table_name=?
                """ + (lockForMutation ? " FOR UPDATE OF t" : ""))) {
            lock.setString(1, deployment.catalog());
            lock.setString(2, table.schema());
            lock.setString(3, table.table());
            try (var rows = lock.executeQuery()) {
                if (!rows.next()) return false;
                controlTable = rows.getObject(1, UUID.class);
            }
        }
        // A separate READ COMMITTED statement sees a concurrent publication that held the lock first.
        try (var read = c.prepareStatement("""
                SELECT 1 FROM iceberg_catalog_publications a
                JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot
                WHERE s.control_table_id=?
                UNION ALL
                SELECT 1 FROM write_commit_reserved_objects s
                WHERE s.control_table_id=? AND iceberg_original_initial_seed(s) LIMIT 1
                """)) {
            read.setObject(1, controlTable);
            read.setObject(2, controlTable);
            try (var rows = read.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Loads the accepted snapshot and its versioned inventory using the caller's transaction. */
    public static IcebergCatalogPublication.Retained load(Connection c, SourceCatalogDeclaration declaration,
            String tenant, UUID controlTable, UUID tableUuid, long snapshot) throws SQLException {
        return materialize(c, loadReference(c, declaration, tenant, controlTable, tableUuid, snapshot));
    }

    private static ReferenceSelection loadReference(Connection c, SourceCatalogDeclaration declaration,
            String tenant, UUID controlTable, UUID tableUuid, long snapshot) throws SQLException {
        if (c.getAutoCommit() || snapshot <= 0 || !"iceberg".equals(declaration.provider())) {
            throw new IllegalArgumentException("Retained Iceberg reads require a transaction and selected snapshot");
        }
        var deployment = declaration.deployment();
        JdbcCatalogWriteGuard.requireCatalog(c, tenant, deployment);
        if (!declaration.equals(JdbcCatalogWriteGuard.currentDeclaration(c, deployment))) {
            throw new SecurityException("Iceberg read deployment differs from its current catalog");
        }
        CatalogWriteObjectReservation.Plan plan;
        try (var read = c.prepareStatement("""
                SELECT s.* FROM iceberg_catalog_publications a
                JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot AND s.fingerprint=a.fingerprint
                WHERE s.control_table_id=? AND s.format_table_uuid=? AND a.snapshot_id=?
                """)) {
            read.setObject(1, controlTable);
            read.setObject(2, tableUuid);
            read.setLong(3, snapshot);
            try (var row = read.executeQuery()) {
                if (!row.next() || !deployment.catalog().equals(row.getString("catalog_name"))
                        || !deployment.incarnation().equals(row.getString("catalog_incarnation"))
                        || deployment.revision() != row.getLong("catalog_revision")
                        || !tenant.equals(row.getString("tenant_id"))) {
                    throw new IllegalStateException("No accepted Iceberg snapshot within the selected deployment");
                }
                plan = new CatalogWriteObjectReservation.Plan(row.getString("execution_id"),
                        row.getString("fingerprint"), deployment, tenant, row.getString("schema_name"),
                        row.getString("table_name"), controlTable, tableUuid, row.getLong("base_snapshot"),
                        StorageType.valueOf(row.getString("provider")), new CatalogObjectMembership.Scope(
                                row.getString("storage_scope"), row.getString("table_root")));
                if (row.next()) throw new IllegalStateException("Ambiguous accepted Iceberg snapshot");
            }
        }
        JdbcWriteCommitObjectAuthority.requireManagedTable(c, plan);
        var accepted = JdbcIcebergCatalogPublication.accepted(c, plan.fingerprint());
        if (accepted == null || accepted.snapshot() != snapshot) {
            throw new IllegalStateException("Iceberg snapshot has no matching committed publication receipt");
        }
        var parent = new IcebergCompactionAdmission.ParentReference(plan, accepted.uri(), snapshot,
                accepted.sequence(), accepted.membershipDigest(), accepted.count());
        return new ReferenceSelection(declaration, parent, accepted);
    }

    static IcebergCatalogPublication.Retained materialize(Connection c, ReferenceSelection reference)
            throws SQLException {
        var parent = reference.parent();
        var inventory = new JdbcIcebergCatalogPublication.Inventory(parent.plan());
        JdbcIcebergCatalogPublication.loadRetained(c, parent.plan(), reference.accepted(), inventory);
        return new IcebergCatalogPublication.Retained(parent.plan(), parent.metadataUri(), parent.snapshot(),
                parent.sequence(), parent.digest(), inventory.receipts());
    }
}
