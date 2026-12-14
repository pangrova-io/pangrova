package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.persistence.file.api.importing.StageImportTransactionAuthority;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenExactIntent;
import org.pangrova.security.api.identity.UserIdentity;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.persistence.file.postgresql.importing.JdbcStageImportStore.denied;

/** Private immutable exact row projection; the caller owns current Stage transaction and manifest lock. */
final class JdbcStageExactIntent {
    private static final ObjectMapper JSON = JsonMapperFactory.create();

    private JdbcStageExactIntent() {}

    static FrozenExactIntent freeze(Connection connection, StageImportStore.State state,
            List<StageImportManifest.JoinedExactCopy> copies, FrozenExactIntent intent,
            UserIdentity identity, StageImportTransactionAuthority authority) throws SQLException {
        UUID id = state.manifest().importId();
        var prior = read(connection, state);
        if (prior.isPresent()) {
            if (!prior.orElseThrow().equals(intent)) throw denied();
            authority.requireExactIntent(connection, state, intent, copies, identity, false);
            return intent;
        }
        if (state.writeBinding().isPresent()
                || !intent.write().destinationTableId().equals(state.manifest().destinationTableId())
                || intent.write().expectedRows() != copies.size()
                || !intent.write().childExecutionId().equals(StageImportRows.childExecutionId(id))) throw denied();
        requireUncancelledJob(connection, state);
        authority.requireExactIntent(connection, state, intent, copies, identity, true);
        insert(connection, id, intent);
        return intent;
    }

    static FrozenExactIntent requireFrozen(Connection connection, StageImportStore.State state,
            List<StageImportManifest.JoinedExactCopy> copies, UserIdentity identity,
            StageImportTransactionAuthority authority) throws SQLException {
        var intent = read(connection, state).orElseThrow(JdbcStageImportStore::denied);
        authority.requireExactIntent(connection, state, intent, copies, identity, false);
        return intent;
    }

    static FrozenStageFile selectFrozenFile(StageImportManifest manifest,
            FrozenExactIntent frozen, List<StageImportManifest.JoinedExactCopy> copies, String sourceSha256) {
        var reference = frozen.rows().locators().stream()
                .filter(locator -> locator.sourceSha256().equals(sourceSha256)).findFirst().orElseThrow(
                        JdbcStageImportStore::denied);
        var joined = copies.stream().filter(copy -> copy.receipt().sourceSha256().equals(sourceSha256))
                .findFirst().orElseThrow(JdbcStageImportStore::denied);
        return frozenFile(manifest, frozen, reference, joined);
    }

    static List<FrozenStageFile> selectFrozenRoster(StageImportManifest manifest,
            FrozenExactIntent frozen, List<StageImportManifest.JoinedExactCopy> copies) {
        var bySource = new HashMap<String, StageImportManifest.JoinedExactCopy>();
        for (var copy : copies) {
            if (bySource.putIfAbsent(copy.receipt().sourceSha256(), copy) != null) throw denied();
        }
        if (bySource.size() != frozen.rows().locators().size()) throw denied();
        return frozen.rows().locators().stream().map(reference -> {
            var selected = bySource.remove(reference.sourceSha256());
            if (selected == null) throw denied();
            return frozenFile(manifest, frozen, reference, selected);
        }).toList();
    }

    private static FrozenStageFile frozenFile(StageImportManifest manifest, FrozenExactIntent frozen,
            StageImportRows.ExactLocator reference, StageImportManifest.JoinedExactCopy joined) {
        var revision = joined.revision();
        var file = org.pangrova.filesystem.api.blob.ExactManagedFileReference.parse(reference.uri(),
                revision.mimeType(), revision.object().size(), revision.object().checksum());
        if (!file.keyGeneration().equals(frozen.rows().keyGeneration())) throw denied();
        return new FrozenStageFile(manifest.importId(), manifest.sha256(),
                frozen.write().childExecutionId(), frozen.write().rowManifestSha256(),
                reference.sourceSha256(), file, revision);
    }

    static void requireUncancelledJob(Connection connection, StageImportStore.State state)
            throws SQLException {
        requireUncancelledJob(connection, state.manifest());
    }

    static void requireUncancelledJob(Connection connection, StageImportManifest manifest) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_jobs WHERE import_id=? AND manifest_sha256=?
                    AND NOT cancel_requested AND terminal IS NULL AND NOT child_submission_started
                    AND submission_json->>'publicationMode'='EXACT_VERSIONED' FOR UPDATE
                """)) {
            query.setObject(1, manifest.importId());
            query.setString(2, manifest.sha256());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
            }
        }
    }

    private static Optional<FrozenExactIntent> read(Connection connection, StageImportStore.State state)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT publication_mode,exact_key_generation,exact_row_locators::text
                FROM stage_import_write_bindings WHERE import_id=?
                """)) {
            query.setObject(1, state.manifest().importId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                if (!StagePublicationMode.EXACT_VERSIONED.name().equals(rows.getString(1))) throw denied();
                var generation = rows.getObject(2, UUID.class);
                try {
                    var locators = JSON.readValue(rows.getString(3),
                            new TypeReference<List<StageImportRows.ExactLocator>>() {});
                    return Optional.of(new FrozenExactIntent(state.writeBinding().orElseThrow(),
                            new StageImportRows.FrozenExactRows(generation, locators)));
                } catch (JsonProcessingException malformed) {
                    throw denied();
                }
            }
        }
    }

    private static void insert(Connection connection, UUID id, FrozenExactIntent intent) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_write_bindings
                    (import_id,child_execution_id,binding_json,publication_mode,exact_key_generation,exact_row_locators)
                VALUES (?,?,?::jsonb,'EXACT_VERSIONED',?,?::jsonb)
                """)) {
            insert.setObject(1, id);
            insert.setString(2, intent.write().childExecutionId());
            insert.setString(3, JSON.writeValueAsString(intent.write()));
            insert.setObject(4, intent.rows().keyGeneration());
            insert.setString(5, JSON.writeValueAsString(intent.rows().locators()));
            if (insert.executeUpdate() != 1) throw denied();
        } catch (JsonProcessingException malformed) {
            throw denied();
        }
    }
}
