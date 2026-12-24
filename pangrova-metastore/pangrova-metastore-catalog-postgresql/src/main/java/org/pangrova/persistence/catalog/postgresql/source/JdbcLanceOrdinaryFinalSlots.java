package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Output;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Recorded;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Slot;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

import java.net.URI;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Only the existing V313 final metadata owner consumes these two exact V192 slots. */
final class JdbcLanceOrdinaryFinalSlots implements LanceOrdinaryFinalObjects.Session {
    private final LanceOrdinaryPublicationInvocation original;
    private final LanceOrdinaryFinalObjects.Candidate candidate;
    private final List<Output> outputs;
    private final SourceCatalogDeployment deployment;
    private final UUID table;
    private final JdbcLanceOrdinaryFileSlots.Transactions transactions;
    private final JdbcLanceOrdinaryFileSlots.Transactions acknowledgements;

    JdbcLanceOrdinaryFinalSlots(LanceOrdinaryPublicationInvocation original,
            LanceOrdinaryFinalObjects.Candidate candidate, SourceCatalogDeployment deployment, UUID table,
            JdbcLanceOrdinaryFileSlots.Transactions transactions,
            JdbcLanceOrdinaryFileSlots.Transactions acknowledgements) {
        this.original = original;
        this.candidate = candidate;
        this.outputs = candidate.outputs(original.publication());
        this.deployment = deployment;
        this.table = table;
        this.transactions = transactions;
        this.acknowledgements = acknowledgements;
    }

    static UUID requireTable(Connection c, SourceCatalogDeployment deployment, LanceOrdinaryPublication publication)
            throws SQLException {
        var source = publication.reservation().base();
        try (var read = c.prepareStatement("""
                SELECT z.table_id FROM table_control_registry z
                JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=z.catalog_name
                    AND n.schema_name=z.schema_name AND n.table_name=z.table_name
                WHERE z.catalog_name=? AND z.catalog_incarnation_id=? AND z.catalog_revision=?
                    AND z.schema_name=? AND z.table_name=? AND z.format='LANCE'
                    AND z.ownership_mode='MANAGED' AND z.state='ACTIVE'
                    AND z.format_table_uuid=? AND z.format_location=?
                FOR SHARE OF z,n
                """)) {
            read.setString(1, deployment.catalog());
            read.setString(2, deployment.incarnation());
            read.setLong(3, deployment.revision());
            read.setString(4, source.key().table().schema());
            read.setString(5, source.key().table().table());
            read.setString(6, source.tableId());
            read.setString(7, source.datasetUri());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original ordinary final table is absent");
                var result = row.getObject("table_id", UUID.class);
                if (row.next()) throw new IllegalStateException("Ambiguous original ordinary final table");
                return result;
            }
        }
    }

    /** A mutation has its own verified transaction. Never report it as a task writer's receipt. */
    static AcceptedSourceClosure appendParent(Connection c, AcceptedSourceSnapshot reference) throws SQLException {
        var closure = JdbcSourceExactClosures.accepted(c, reference).orElseThrow();
        try (var query = c.prepareStatement("""
                SELECT ordinary_append_mutation_parent(p) OR ordinary_direct_btree_parent(p)
                    OR ordinary_remapped_btree_parent(p)
                FROM managed_source_publications p WHERE p.fingerprint=?
                """)) {
            query.setString(1, reference.membershipId());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original APPEND parent is missing");
                if (!row.getBoolean(1)) requireSealed(c, reference);
            }
        }
        return closure;
    }

    static void requireSealed(Connection c, AcceptedSourceSnapshot reference) throws SQLException {
        sealedTransaction(c, reference);
    }

    /** Reopen the original independently verified transaction receipt of the same accepted version. */
    static ExactReceipt sealedTransaction(Connection c, AcceptedSourceSnapshot reference) throws SQLException {
        if (StorageObjectScope.remoteProvider(reference.datasetUri()).isEmpty() || reference.version() <= 0
                || reference.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Not an original ordinary snapshot");
        }
        try (var read = c.prepareStatement("""
                SELECT p.*,s.data_count,t.uri AS retained_txn_uri,t.provider AS retained_txn_provider,
                    t.storage_scope AS retained_txn_scope,t.object_key AS retained_txn_key,
                    t.object_version AS retained_txn_version,t.bytes AS retained_txn_bytes,
                    t.sha256 AS retained_txn_sha256
                FROM managed_source_publications p
                JOIN managed_source_exact_closure_intents ci USING(fingerprint)
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_source_prepare_invocations i ON i.invocation_id=s.invocation_id
                    AND i.fingerprint=p.fingerprint AND i.state='DRAINED' AND i.response_sha256=s.response_sha256
                JOIN iceberg_object_owners o ON o.fingerprint=p.fingerprint
                    AND o.ordinary_publication_fingerprint=p.fingerprint
                JOIN write_commit_reserved_objects m ON m.fingerprint=p.fingerprint
                    AND m.uri=p.dataset_uri||'/'||p.manifest_relative_path
                    AND m.bytes=p.manifest_size AND m.sha256=p.manifest_sha256 AND m.state='VERIFIED'
                    AND m.provider=upper(split_part(p.dataset_uri,'://',1))
                    AND m.storage_scope=p.exact_revision_scope_sha256
                JOIN managed_source_exact_closure_receipts r ON r.fingerprint=s.fingerprint
                    AND r.relative_path=s.manifest_relative_path AND r.provider=m.provider
                    AND r.scope_sha256=m.storage_scope AND r.object_key=m.object_key
                    AND r.version_id=m.object_version AND r.size_bytes=m.bytes
                    AND r.content_sha256=encode(m.sha256,'hex')
                JOIN write_commit_reserved_objects t ON t.fingerprint=p.fingerprint
                    AND t.uri=p.dataset_uri||'/'||ordinary_final_transaction_relative(p.fingerprint)
                    AND t.state='VERIFIED' AND t.provider=upper(split_part(p.dataset_uri,'://',1))
                    AND t.storage_scope=p.exact_revision_scope_sha256
                JOIN managed_source_objects x ON x.fingerprint=p.fingerprint
                    AND x.relative_path=ordinary_final_transaction_relative(p.fingerprint)
                    AND x.purpose='SOURCE' AND x.size_bytes=t.bytes
                WHERE p.fingerprint=? AND p.published_version=p.base_version+1
                    AND ci.scope_sha256=p.exact_revision_scope_sha256
                    AND (ci.base_membership IS NOT DISTINCT FROM p.inherited_membership
                        OR (p.dataset_uri LIKE 's3://%' AND p.inherited_membership IS NULL))
                    AND ((p.base_version=0 AND ci.base_membership IS NULL)
                        OR (p.base_version>0 AND EXISTS (
                            SELECT 1 FROM managed_source_publications b
                            JOIN managed_source_exact_closure_seals bs ON bs.fingerprint=b.fingerprint
                            WHERE b.fingerprint=ci.base_membership AND b.state='ACCEPTED'
                                AND (EXISTS (SELECT 1 FROM iceberg_object_owners bo
                                    WHERE bo.ordinary_publication_fingerprint=b.fingerprint
                                        AND bo.fingerprint=b.fingerprint)
                                    OR ordinary_append_mutation_parent(b)
                                    OR (p.inherited_membership=b.fingerprint
                                        AND (ordinary_direct_btree_parent(b) OR ordinary_remapped_btree_parent(b))
                                        AND (EXISTS (SELECT 1 FROM managed_lance_btree_invalidations v
                                                WHERE v.invalidated_membership=p.fingerprint)
                                            OR (p.state='PREPARED' AND EXISTS (
                                                SELECT 1 FROM write_commit_journal w
                                                WHERE w.commit_fingerprint=p.fingerprint AND w.query_id=p.execution_id
                                                    AND w.write_mode IN ('UPDATE','MERGE'))))))
                                AND b.published_version=p.base_version AND b.table_id=p.table_id
                                AND b.tenant_id=p.tenant_id AND b.catalog_name=p.catalog_name
                                AND b.catalog_incarnation=p.catalog_incarnation
                                AND b.catalog_revision=p.catalog_revision
                                AND b.generation=p.generation AND b.dataset_uri=p.dataset_uri
                                AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
                                AND b.schema_sha256=p.schema_sha256)))
                    AND p.state IN ('PREPARED','ACCEPTED')
                    AND (SELECT count(*) FROM write_commit_reserved_objects x WHERE x.fingerprint=p.fingerprint)=2
                    AND (SELECT count(*) FROM managed_source_prepare_invocations x WHERE x.fingerprint=p.fingerprint)=1
                FOR SHARE OF p,s,i,o,m,r,t,x
                """)) {
            read.setString(1, reference.membershipId());
            try (var row = read.executeQuery()) {
                var deployment = reference.deployment();
                if (!row.next() || !deployment.catalog().equals(row.getString("catalog_name"))
                        || !deployment.incarnation().equals(row.getString("catalog_incarnation"))
                        || deployment.revision() != row.getLong("catalog_revision")
                        || !reference.tenant().equals(row.getString("tenant_id"))
                        || !reference.tableId().equals(row.getString("table_id"))
                        || reference.generation() != row.getLong("generation")
                        || reference.version() != row.getLong("published_version")
                        || !reference.datasetUri().equals(row.getString("dataset_uri"))
                        || !reference.exactRevisionScopeSha256().equals(row.getString("exact_revision_scope_sha256"))
                        || !reference.manifestRelativePath().equals(row.getString("manifest_relative_path"))
                        || !reference.namingScheme().equals(row.getString("naming_scheme"))
                        || !java.util.Arrays.equals(reference.manifestSha256(), row.getBytes("manifest_sha256"))
                        || !java.util.Arrays.equals(reference.schemaSha256(), row.getBytes("schema_sha256"))
                        || reference.manifestSize() != row.getLong("manifest_size")
                        || (row.getLong("data_count") == 0) != (row.getLong("row_count") == 0)) {
                    throw new IllegalStateException("Ordinary snapshot lacks its original complete final seal");
                }
                var receipt = new ExactReceipt(row.getString("retained_txn_uri"),
                        new ExactObjectRevision(org.pangrova.common.enums.StorageType.valueOf(
                                row.getString("retained_txn_provider")), row.getString("retained_txn_scope"),
                                row.getString("retained_txn_key"), row.getString("retained_txn_version"),
                                row.getLong("retained_txn_bytes")),
                        HexFormat.of().formatHex(row.getBytes("retained_txn_sha256")));
                if (row.next()) throw new IllegalStateException("Ambiguous original ordinary final seal");
                return receipt;
            }
        }
    }

    @Override
    public LanceOrdinaryPublicationInvocation original() {
        return original;
    }

    @Override
    public SourceCatalogDeployment deployment() { return deployment; }

    @Override
    public void requireCurrent() {
        transactions.run(c -> null);
    }

    @Override
    public List<Recorded> reserve() {
        return transactions.run(c -> {
            var retained = read(c);
            if (retained.isEmpty()) {
                for (Output output : outputs) insert(c, slot(UUID.randomUUID(), output));
                retained = read(c);
            }
            return requireInventory(retained);
        });
    }

    private List<Recorded> requireInventory(List<Recorded> retained) {
        var sorted = new ArrayList<Recorded>(outputs.size());
        for (var output : outputs) {
            var matched = retained.stream().filter(row -> row.slot().output().equals(output)).toList();
            if (matched.size() != 1) {
                throw new IllegalStateException("Final metadata differs from its original complete reservation");
            }
            sorted.add(matched.get(0));
        }
        if (sorted.size() != retained.size()) {
            throw new IllegalStateException("Unexpected original final metadata slot");
        }
        return List.copyOf(sorted);
    }

    @Override
    public void start(Slot slot) {
        transactions.run(c -> {
            var current = requireSlot(c, slot);
            if (current.state() != CatalogWriteObjectState.RESERVED) {
                throw new IllegalStateException("Original final metadata can be submitted only once");
            }
            advance(c, slot, CatalogWriteObjectState.STARTED, null);
            return null;
        });
    }

    @Override
    public void acknowledge(Slot slot, ExactObjectRevision revision) {
        requireRevision(slot, revision);
        JdbcObjectAcknowledgement.record(recorded -> acknowledgements.run(c -> {
            var current = requireSlot(c, slot);
            if (current.state() == CatalogWriteObjectState.STARTED) {
                advance(c, slot, CatalogWriteObjectState.ACKNOWLEDGED, revision.versionId());
            } else if (!current.revision().equals(Optional.of(revision))) {
                throw new IllegalStateException("Final metadata differs from the original provider acknowledgement");
            }
            recorded.accept(revision);
            return null;
        }), () -> acknowledged(slot));
    }

    @Override
    public ExactObjectRevision acknowledged(Slot slot) {
        return transactions.run(c -> requireSlot(c, slot).revision().orElseThrow());
    }

    @Override
    public ExactReceipt confirm(Slot slot, ExactObjectRevision revision, String digest) {
        requireRevision(slot, revision);
        if (!Sha256Digests.equalSha256(slot.output().sha256(), digest)) {
            throw new IllegalArgumentException("Independent final metadata readback differs from its closed bytes");
        }
        return transactions.run(c -> {
            var current = requireSlot(c, slot);
            if (!current.revision().equals(Optional.of(revision))) {
                throw new IllegalStateException("Final metadata readback differs from its retained original version");
            }
            if (current.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
                advance(c, slot, CatalogWriteObjectState.VERIFIED, revision.versionId());
            } else if (current.state() != CatalogWriteObjectState.VERIFIED) {
                throw new IllegalStateException("Final metadata requires an acknowledged original version");
            }
            return receipt(slot, revision);
        });
    }

    @Override
    public List<ExactReceipt> verified() {
        return transactions.run(this::verified);
    }

    private List<ExactReceipt> verified(Connection connection) throws SQLException {
        return requireInventory(read(connection)).stream().map(row -> {
            if (row.state() != CatalogWriteObjectState.VERIFIED) {
                throw new IllegalStateException("Original final metadata is not independently verified");
            }
            return receipt(row.slot(), row.revision().orElseThrow());
        }).toList();
    }

    @Override
    public PreparedSourcePublication seal() {
        return transactions.run(connection -> {
            var finalObjects = verified(connection);
            var manifest = finalObjects.get(1);
            var publication = original.publication();
            var reservation = publication.reservation();
            var base = reservation.base();
            var data = publication.winners().stream().flatMap(value -> value.data().stream())
                    .sorted(Comparator.comparing(ExactReceipt::uri)).toList();
            var selected = data.stream().map(value -> new CatalogObjectMembership.Required(value.uri(),
                    value.revision().sizeBytes())).toList();
            var scope = new CatalogObjectMembership.Scope(reservation.exactRevisionScopeSha256(), base.datasetUri());
            var closure = CatalogObjectMembership.verifyExact(scope, selected.iterator(), data.iterator());
            var objects = java.util.stream.Stream.concat(data.stream(), finalObjects.stream())
                    .map(value -> new SourceObjectPage.ObjectReference(
                            value.uri().substring(base.datasetUri().length() + 1), value.revision().sizeBytes(),
                            SourceObjectPurpose.SOURCE)).sorted(Comparator.comparing(
                                    SourceObjectPage.ObjectReference::relativePath)).toList();
            var page = new SourceObjectPage(0, "", objects, SourceObjectPage.digest(objects), true);
            var reference = new AcceptedSourceSnapshot(deployment, base.key().tenant(), base.tableId(),
                    base.generation(), base.datasetUri(), Math.addExact(base.version(), 1),
                    reservation.manifestRelativePath(),
                    HexFormat.of().parseHex(manifest.sha256()), base.schemaSha256(), manifest.revision().sizeBytes(),
                    "V2", reservation.fingerprint(), deployment.revision(), reservation.exactRevisionScopeSha256());
            var prepared = new PreparedSourcePublication(reference, publication.rows(), objects.size(),
                    page.sha256(), publication.inheritedMembership());
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, prepared, page);
            // These are the actual joined SDK candidate bytes received before final provider transfer.
            // The two final provider receipts remain independent, durable original V192 evidence.
            var joined = candidate.joinedSha256();
            JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.issuance(), joined);
            JdbcSourceExactClosures.admitOriginalOrdinary(connection, original, prepared, manifest,
                    closure.objectCount(scope), closure.digest(scope), selected.iterator(), data.iterator(), joined,
                    candidate.removedDataPaths());
            return prepared;
        });
    }

    private ExactReceipt receipt(Slot slot, ExactObjectRevision revision) {
        return new ExactReceipt(uri(slot.output()), revision, slot.output().sha256());
    }

    private static void requireRevision(Slot slot, ExactObjectRevision revision) {
        if (!slot.target().acknowledged(revision.versionId()).equals(revision)) {
            throw new IllegalArgumentException("Final provider receipt differs from its exact original reservation");
        }
    }

    private Recorded requireSlot(Connection c, Slot slot) throws SQLException {
        return requireInventory(read(c)).stream().filter(row -> row.slot().equals(slot)).findFirst()
                .orElseThrow(() -> new IllegalStateException("No original final metadata slot"));
    }

    private String uri(Output output) {
        return original.publication().reservation().base().datasetUri() + "/" + output.relativePath();
    }

    private Slot slot(UUID id, Output output) { return slot(original, id, output); }

    private static Slot slot(LanceOrdinaryPublicationInvocation original, UUID id, Output output) {
        var scope = original.publication().reservation().exactRevisionScopeSha256();
        var provider = StorageObjectScope.requireRemoteProvider(
                original.publication().reservation().base().datasetUri());
        return new Slot(id, output, new ExactObjectRevision.Target(provider, scope,
                URI.create(original.publication().reservation().base().datasetUri() + "/" + output.relativePath())
                        .getRawPath().substring(1), output.bytes()));
    }

    private List<Recorded> read(Connection c) throws SQLException {
        return read(c, original, deployment, table);
    }

    private static List<Recorded> read(Connection c, LanceOrdinaryPublicationInvocation original,
            SourceCatalogDeployment deployment, UUID table) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT * FROM write_commit_reserved_objects WHERE fingerprint=? ORDER BY uri FOR UPDATE
                """)) {
            read.setString(1, original.issuance().fingerprint());
            try (var row = read.executeQuery()) {
                var result = new ArrayList<Recorded>();
                while (row.next()) result.add(recorded(row, original, deployment, table));
                return List.copyOf(result);
            }
        }
    }

    private static Recorded recorded(ResultSet row, LanceOrdinaryPublicationInvocation original,
            SourceCatalogDeployment deployment, UUID table) throws SQLException {
        var reservation = original.publication().reservation();
        var base = reservation.base();
        String root = base.datasetUri();
        String location = row.getString("uri");
        if (!location.startsWith(root + "/") || !table.equals(row.getObject("control_table_id", UUID.class))
                || !reservation.executionId().equals(row.getString("execution_id"))
                || !base.key().tenant().equals(row.getString("tenant_id"))
                || !deployment.catalog().equals(row.getString("catalog_name"))
                || !deployment.incarnation().equals(row.getString("catalog_incarnation"))
                || deployment.revision() != row.getLong("catalog_revision")
                || !base.key().table().schema().equals(row.getString("schema_name"))
                || !base.key().table().table().equals(row.getString("table_name"))
                || !root.equals(row.getString("table_root"))
                || !StorageObjectScope.requireRemoteProvider(root).name().equals(row.getString("provider"))
                || !reservation.exactRevisionScopeSha256().equals(row.getString("storage_scope"))
                || row.getString("ordinary_slot_role") != null) {
            throw new IllegalStateException("Final metadata slot differs from its original publication owner");
        }
        var output = new Output(location.substring(root.length() + 1), row.getLong("bytes"),
                HexFormat.of().formatHex(row.getBytes("sha256")));
        var slot = slot(original, row.getObject("reservation", UUID.class), output);
        if (!slot.target().objectKey().equals(row.getString("object_key"))) {
            throw new IllegalStateException("Final metadata key differs from its exact original reservation");
        }
        return new Recorded(slot, CatalogWriteObjectState.valueOf(row.getString("state")),
                Optional.ofNullable(row.getString("object_version")).map(slot.target()::acknowledged));
    }

    /** Return only two existing immutable slots, in their original SDK transaction/manifest order. */
    static Optional<LanceOrdinaryFinalObjects.RecoveryPlan> recovery(Connection c,
            LanceOrdinaryPublicationInvocation original, SourceCatalogDeployment deployment, UUID table,
            byte[] joined, com.google.protobuf.ByteString observedStage, List<String> removedDataPaths)
            throws SQLException {
        var retained = read(c, original, deployment, table);
        if (retained.size() != 2 || retained.stream().anyMatch(value -> value.revision().isEmpty())) {
            return Optional.empty();
        }
        var publication = original.publication();
        var ordered = List.of(publication.transactionRelativePath(), publication.reservation().manifestRelativePath())
                .stream().map(path -> retained.stream()
                        .filter(value -> value.slot().output().relativePath().equals(path)).findFirst().orElseThrow(
                                () -> new IllegalStateException("Original recovery final slot is absent"))).toList();
        return Optional.of(new LanceOrdinaryFinalObjects.RecoveryPlan(original, deployment, ordered, joined,
                observedStage, removedDataPaths));
    }

    private void insert(Connection c, Slot slot) throws SQLException {
        var target = slot.target();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, java.util.List.of(
                new PackRegistration(target.provider().name(), target.objectKey(), null)));
        var reservation = original.publication().reservation();
        var base = reservation.base();
        try (var insert = c.prepareStatement("""
                INSERT INTO write_commit_reserved_objects
                (reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
                 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
                 table_root,uri,object_key,bytes,sha256)
                VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,?,?,?,?,?,?,?)
                """)) {
            int i = 1;
            insert.setObject(i++, slot.id());
            insert.setString(i++, reservation.fingerprint());
            insert.setString(i++, reservation.executionId());
            insert.setString(i++, base.key().tenant());
            insert.setString(i++, deployment.catalog());
            insert.setString(i++, deployment.incarnation());
            insert.setLong(i++, deployment.revision());
            insert.setString(i++, base.key().table().schema());
            insert.setString(i++, base.key().table().table());
            insert.setObject(i++, table);
            insert.setString(i++, slot.target().provider().name());
            insert.setString(i++, reservation.exactRevisionScopeSha256());
            insert.setString(i++, base.datasetUri());
            insert.setString(i++, uri(slot.output()));
            insert.setString(i++, slot.target().objectKey());
            insert.setLong(i++, slot.output().bytes());
            insert.setBytes(i, HexFormat.of().parseHex(slot.output().sha256()));
            insert.executeUpdate();
        }
    }

    private static void advance(Connection c, Slot slot, CatalogWriteObjectState state, String version)
            throws SQLException {
        try (var update = c.prepareStatement(
                "UPDATE write_commit_reserved_objects SET state=?,object_version=? WHERE reservation=?")) {
            update.setString(1, state.name());
            update.setString(2, version);
            update.setObject(3, slot.id());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Final metadata slot was absent");
        }
    }
}
