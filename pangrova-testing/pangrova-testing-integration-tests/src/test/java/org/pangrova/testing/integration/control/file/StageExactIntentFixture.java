package org.pangrova.testing.integration.control.file;

import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.secret.SecretReference;
import org.pangrova.security.secret.file.FileSecretProvider;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Genuine isolated external key and PostgreSQL current private intent observer, with no child producer. */
final class StageExactIntentFixture {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);

    private StageExactIntentFixture() {}

    static ExternalGenerations generations(Path directory) throws Exception {
        return ExternalGenerations.create(directory);
    }

    record ExternalGenerations(FileCapabilityKeys original, FileCapabilityKeys rotated,
                                       FileSecretProvider resolver) {
        static ExternalGenerations create(java.nio.file.Path directory) throws Exception {
            Files.createDirectory(directory);
            UUID first = UUID.randomUUID();
            UUID second = UUID.randomUUID();
            for (String name : List.of("first", "second")) {
                byte[] key = new byte[32];
                new java.security.SecureRandom().nextBytes(key);
                try {
                    Files.writeString(directory.resolve(name), Base64.getEncoder().encodeToString(key));
                } finally {
                    Arrays.fill(key, (byte) 0);
                }
            }
            var refs = Map.of(first, SecretReference.parse("file://first"),
                    second, SecretReference.parse("file://second"));
            return new ExternalGenerations(new FileCapabilityKeys(first, refs),
                    new FileCapabilityKeys(second, refs), new FileSecretProvider(directory));
        }

        ManagedFileCapabilityKeyring first() { return original.open(resolver); }
        ManagedFileCapabilityKeyring second() { return rotated.open(resolver); }
        ManagedFileCapabilityKeyring withoutOriginal() {
            var active = rotated.activeGeneration();
            return new FileCapabilityKeys(active, Map.of(active, rotated.generations().get(active))).open(resolver);
        }
    }

    static StageImportStore.FrozenExactIntent freeze(DataSource db, ObjectLocation destination,
            StageOriginalLateReceiptIntegrationTest.Attempt attempt, ManagedFileCapabilityKeyring keys,
            StageImportJobStore.Destination target,
            StageImportRows.Plan plan) throws Exception {
        var t = target.target();
        var binding = new StageImportStore.StageWriteIntent(plan.childExecutionId(), target.tableId(), t.catalog(),
                t.schema(), t.table(), t.fileColumn(), target.physicalTableId(), target.catalogIncarnation(),
                target.catalogRevision(), target.baseVersion(), plan.rowManifestSha256(),
                plan.sqlSha256(), plan.expectedRows());
        var intent = new StageImportStore.FrozenExactIntent(binding, StageImportRows.freezeExactRows(plan, keys));
        var store = StageOriginalLateReceiptIntegrationTest.exactIntentStore(db, destination, keys);
        var manifest = attempt.manifest();
        assertThat(store.freezeExactIntent(manifest.importId(), manifest.sha256(), intent, USER, attempt.owner()))
                .isEqualTo(intent);
        assertThat(store.requireFrozenExactIntent(manifest.importId(), manifest.sha256(), USER, attempt.owner()))
                .isEqualTo(intent);
        assertThatThrownBy(() -> store.read(manifest.importId(), manifest.sha256(), USER, attempt.owner()))
                .isInstanceOf(AccessDeniedException.class);
        assertNoChild(db, manifest.importId(), intent);
        return intent;
    }

    static void assertNoChild(DataSource db, UUID id, StageImportStore.FrozenExactIntent intent)
            throws Exception {
        String child = intent.write().childExecutionId();
        try (var connection = db.getConnection(); var select = connection.prepareStatement("""
                SELECT publication_mode,exact_key_generation,jsonb_array_length(exact_row_locators),
                  EXISTS(SELECT 1 FROM execution_anchor WHERE execution_id=?),
                  EXISTS(SELECT 1 FROM query_state_journal WHERE query_id=?),
                  EXISTS(SELECT 1 FROM write_commit_journal WHERE query_id=?),
                  EXISTS(SELECT 1 FROM write_commit_receipts WHERE query_id=?),
                  EXISTS(SELECT 1 FROM managed_source_publications WHERE execution_id=?)
                FROM stage_import_write_bindings WHERE import_id=?
                """)) {
            for (int i = 1; i <= 5; i++) select.setString(i, child);
            select.setObject(6, id);
            try (var rows = select.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("EXACT_VERSIONED");
                assertThat(rows.getObject(2, UUID.class)).isEqualTo(intent.rows().keyGeneration());
                assertThat(rows.getInt(3)).isEqualTo(intent.write().expectedRows());
                for (int i = 4; i <= 8; i++) assertThat(rows.getBoolean(i)).isFalse();
            }
        }
    }

    static void requireCurrentIntent(Connection c, StageImportStore.State state,
            StageImportStore.FrozenExactIntent intent, List<StageImportManifest.JoinedExactCopy> joined,
            ManagedFileCapabilityKeyring exactKeys, boolean initial) throws SQLException {
        if (exactKeys == null || initial && !exactKeys.activeGeneration().equals(intent.rows().keyGeneration())) {
            throw new AccessDeniedException("Private fixture has no active exact locator generation");
        }
        var manifest = state.manifest();
        var write = intent.write();
        var target = exactDestination(c, manifest);
        if (!target.tableId().equals(write.destinationTableId())
                || !target.physicalTableId().equals(write.physicalTableId())
                || !target.catalogIncarnation().equals(write.catalogIncarnation())
                || target.catalogRevision() != write.catalogRevision()
                || target.baseVersion() != write.baseVersion()
                || !target.target().equals(new StageImportRows.Target(write.catalogName(), write.schemaName(),
                        write.tableName(), write.fileColumn()))) {
            throw new AccessDeniedException("Private fixture original target differs");
        }
        var plan = StageImportRows.replayExactPlan(manifest, joined, intent.rows(), exactKeys, target.target());
        if (!plan.childExecutionId().equals(write.childExecutionId()) || plan.expectedRows() != write.expectedRows()
                || !plan.rowManifestSha256().equals(write.rowManifestSha256())
                || !plan.sqlSha256().equals(write.sqlSha256())) {
            throw new AccessDeniedException("Private fixture frozen row identity differs");
        }
    }

    static void requireOriginalWriteBase(Connection c, StageImportManifest manifest,
            StageImportStore.StageWriteIntent binding) throws SQLException {
        // The orchestration-only fixture uses the recorded destination, not a live connector catalog.
        if (exactDestination(c, manifest).baseVersion() != binding.baseVersion()) {
            throw new AccessDeniedException("Private fixture original base differs");
        }
    }

    private static StageImportJobStore.Destination exactDestination(Connection c, StageImportManifest manifest)
            throws java.sql.SQLException {
        try (var select = c.prepareStatement("""
                SELECT submission_json::text FROM stage_import_jobs
                WHERE import_id=? AND manifest_sha256=? AND tenant_id=? AND principal=?
                """)) {
            select.setObject(1, manifest.importId());
            select.setString(2, manifest.sha256());
            select.setString(3, manifest.tenantId());
            select.setString(4, manifest.principal());
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw new AccessDeniedException("Private fixture original submission absent");
                return org.pangrova.common.json.JsonMapperFactory.create().readValue(rows.getString(1),
                        StageImportJobStore.Submission.class).destination();
            } catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
                throw new AccessDeniedException("Private fixture original submission invalid");
            }
        }
    }

}
