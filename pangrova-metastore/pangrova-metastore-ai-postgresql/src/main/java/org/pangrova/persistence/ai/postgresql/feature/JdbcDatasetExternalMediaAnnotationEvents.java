package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Action;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Command;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Event;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Target;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetState;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Metadata-only review journal serialized by the existing publication owner, not an alternate Dataset owner. */
final class JdbcDatasetExternalMediaAnnotationEvents {
    private static final String TABLE = "training_dataset_external_media_annotation_events";
    private static final String EVENT_FIELDS = """
            event_id,annotation_id,previous_event_id,action,manifest_sha256,media_root_sha256,member_id,
            sample_offset,sample_length,taxonomy_sha256,annotation_sha256,actor,recorded_at,withdrawn_approval_event_id
            """;

    private JdbcDatasetExternalMediaAnnotationEvents() {}

    static Event append(Connection connection, Key key, Command command, String actor, Instant now)
            throws SQLException {
        var original = JdbcTrainingDatasetLifecycleStore.require(connection, key, true);
        JdbcTrainingDatasetLifecycleStore.requireUnexpired(original, now);
        var target = command.target();
        if (original.state() != TrainingDatasetState.PUBLISHED || original.pinState() != TrainingDatasetPinState.PINNED
                || original.readManifestSha256().filter(target.manifestSha256()::equals).isEmpty()) {
            throw new IllegalStateException("Annotation review lost the original retained Dataset release");
        }
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var definition = CanonicalJsonMapper.readValueUnchecked(
                logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        var declared = definition.required("external_media");
        DatasetExternalMediaManifest.Declaration declaration;
        DatasetExternalMediaManifest manifest;
        String root;
        if (DatasetMediaPageDeclaration.isPaged(declared)) {
            var header = DatasetMediaPageDeclaration.readHeader(declared);
            int ordinal = JdbcDatasetExternalMediaRoots.declarationOrdinal(connection, key, target.memberId())
                    .orElseThrow(() -> new IllegalArgumentException("No original annotation sample member"));
            var page = JdbcDatasetExternalMediaRoots.findPage(connection, key, ordinal).orElseThrow();
            declaration = JdbcDatasetExternalMediaRoots.pagedDeclaration(connection, key, header, ordinal)
                    .orElseThrow().declaration();
            manifest = new DatasetExternalMediaManifest(page.definitionSha256(), page.retainThrough(), page.members());
            root = page.rootSha256();
        } else {
            manifest = JdbcDatasetExternalMediaRoots.find(connection, key).orElseThrow(
                    () -> new IllegalArgumentException("No original media release is available for review"));
            declaration = DatasetExternalMediaManifest.Declaration.readExact(declared.toString());
            root = manifest.sha256();
        }
        if (!Sha256Digests.equalSha256(root, target.mediaRootSha256())) {
            throw new IllegalArgumentException("Annotation media root differs from the original release");
        }
        if (DatasetMediaPageDeclaration.isPaged(declared)) declaration.require(manifest);
        target.requireMember(manifest.members().stream().filter(member -> member.memberId().equals(target.memberId()))
                .findFirst().orElseThrow(() -> new IllegalArgumentException("No original annotation sample member")));
        var repeat = read(connection, key, command.eventId());
        if (command.action() == Action.APPROVE) {
            declaration.require(manifest);
            // A new positive decision is data-use evidence, unlike historical replay
            // or negative review metadata. Serialize it against every data ancestor.
            // Lock ancestry before the existing original media object custody fence.
            if (repeat.isEmpty() && JdbcDatasetMediaApprovalChain.hasDerivation(connection, key)) {
                JdbcDatasetMediaApprovalChain.lockRows(connection, key);
                if (!JdbcDatasetMediaApprovalChain.available(connection, key, target.manifestSha256(), now)) {
                    throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                            "Derived Dataset approval requires its original retained media lineage and approvals");
                }
            }
            requireApprovalCustody(connection, key, original.definition().source(), original.definition().pinOwner(),
                    declaration, target);
        }
        if (repeat.isPresent()) {
            var recorded = repeat.orElseThrow();
            if (!recorded.command().equals(command) || !recorded.actor().equals(actor)) {
                throw new IllegalArgumentException("Annotation replay differs from its original authenticated action");
            }
            return recorded;
        }
        var previous = head(connection, key, command.annotationId());
        command.requireTransition(previous.orElse(null), actor);
        if (command.withdrawalOf() != null) {
            var historical = read(connection, key, command.withdrawalOf()).orElseThrow(
                    () -> new IllegalArgumentException("No historical approval within the original release"));
            command.requireHistoricalApproval(historical);
            if (isWithdrawn(connection, key, command.withdrawalOf())) {
                throw new IllegalArgumentException("The exact historical approval was already withdrawn");
            }
        }
        var event = new Event(command, actor, now);
        try (var insert = connection.prepareStatement("INSERT INTO " + TABLE
                + " (tenant_id,catalog_name,schema_name,dataset_name,version," + EVENT_FIELDS
                + ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            int i = bindKey(insert, key, 1);
            insert.setObject(i++, command.eventId());
            insert.setObject(i++, command.annotationId());
            insert.setObject(i++, command.predecessor());
            insert.setString(i++, command.action().name());
            insert.setString(i++, target.manifestSha256());
            insert.setString(i++, target.mediaRootSha256());
            insert.setString(i++, target.memberId());
            insert.setLong(i++, target.offset());
            insert.setLong(i++, target.length());
            insert.setString(i++, target.taxonomySha256());
            insert.setString(i++, command.annotationSha256());
            insert.setString(i++, actor);
            setInstant(insert, i++, now);
            insert.setObject(i, command.withdrawalOf());
            if (insert.executeUpdate() != 1) {
                throw new SQLException("Annotation event did not persist");
            }
        }
        return read(connection, key, event.command().eventId()).orElseThrow();
    }

    static void requireApprovalCustody(Connection connection, Key key, Source source, String ownerId,
            DatasetExternalMediaManifest.Declaration declaration, Target target) throws SQLException {
        // A positive review is evidence for subsequent publication. Join the original active custody
        // in the same transaction as recording it; negative reviews and withdrawals do not grant use.
        JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, source, ownerId, declaration,
                java.util.Set.of(target.memberId()));
    }

    private static boolean isWithdrawn(Connection connection, Key key, UUID approval) throws SQLException {
        try (var query = connection.prepareStatement("SELECT 1 FROM " + TABLE + WHERE_KEY
                + " AND action='WITHDRAW' AND COALESCE(withdrawn_approval_event_id,previous_event_id)=?")) {
            query.setObject(bindKey(query, key, 1), approval);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static Optional<Event> read(Connection connection, Key key, UUID eventId) throws SQLException {
        try (var query = connection.prepareStatement("SELECT " + EVENT_FIELDS + " FROM " + TABLE + WHERE_KEY
                + " AND event_id=?")) {
            query.setObject(bindKey(query, key, 1), eventId);
            try (var rows = query.executeQuery()) {
                return rows.next() ? Optional.of(event(rows)) : Optional.empty();
            }
        }
    }

    private static Optional<Event> head(Connection connection, Key key, UUID annotationId) throws SQLException {
        try (var query = connection.prepareStatement("SELECT " + EVENT_FIELDS + " FROM " + TABLE + " review_head"
                + WHERE_KEY + " AND annotation_id=? AND withdrawn_approval_event_id IS NULL"
                + " AND NOT EXISTS (SELECT 1 FROM " + TABLE + " next"
                + " WHERE next.withdrawn_approval_event_id IS NULL"
                + " AND (next.tenant_id,next.catalog_name,next.schema_name,next.dataset_name,next.version,"
                + " next.previous_event_id)=(review_head.tenant_id,review_head.catalog_name,review_head.schema_name,"
                + " review_head.dataset_name,review_head.version,review_head.event_id))")) {
            query.setObject(bindKey(query, key, 1), annotationId);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                var current = event(rows);
                if (rows.next()) {
                    throw new SQLException("Annotation journal is not linear");
                }
                return Optional.of(current);
            }
        }
    }

    private static Event event(ResultSet row) throws SQLException {
        var target = new Target(row.getString(5), row.getString(6), row.getString(7), row.getLong(8),
                row.getLong(9), row.getString(10));
        var command = new Command(row.getObject(1, UUID.class), row.getObject(2, UUID.class),
                row.getObject(3, UUID.class), Action.valueOf(row.getString(4)), target,
                row.getString("annotation_sha256"), row.getObject("withdrawn_approval_event_id", UUID.class));
        return new Event(command, row.getString("actor"), getInstant(row, "recorded_at"));
    }
}
