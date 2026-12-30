package org.pangrova.testing.integration.control.file;

import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.secret.SecretReference;
import org.pangrova.security.secret.file.FileSecretProvider;

import java.nio.file.Files;
import java.nio.file.Path;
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

    static StageImportStore.FrozenExactIntent freeze(MetaExactIssuer db, ObjectLocation destination,
            MetaExactIssuer.Attempt attempt, ManagedFileCapabilityKeyring keys,
            StageImportJobStore.Destination target,
            StageImportRows.Plan plan) throws Exception {
        var t = target.target();
        var binding = new StageImportStore.StageWriteIntent(plan.childExecutionId(), target.tableId(), t.catalog(),
                t.schema(), t.table(), t.fileColumn(), target.physicalTableId(), target.catalogIncarnation(),
                target.catalogRevision(), target.baseVersion(), plan.rowManifestSha256(),
                plan.sqlSha256(), plan.expectedRows());
        var intent = new StageImportStore.FrozenExactIntent(binding, StageImportRows.freezeExactRows(plan, keys));
        var store = db.meta.exactRole(destination, keys).publication();
        var manifest = attempt.manifest();
        assertThat(store.freezeExactIntent(manifest.importId(), manifest.sha256(), intent, USER, attempt.owner()))
                .isEqualTo(intent);
        assertThat(store.requireFrozenExactIntent(manifest.importId(), manifest.sha256(), USER, attempt.owner()))
                .isEqualTo(intent);
        assertThatThrownBy(() -> store.allowChildSubmission(attempt.jobs().owned(manifest.importId(),
                attempt.owner()), attempt.owner())).isInstanceOf(AccessDeniedException.class);
        assertNoChild(db, manifest.importId(), intent, attempt.owner());
        return intent;
    }

    static void assertNoChild(MetaExactIssuer db, UUID id, StageImportStore.FrozenExactIntent intent,
            org.pangrova.execution.api.ownership.ExecutionAnchor owner) {
        var job = db.role.jobs().owned(id, owner);
        assertThat(job.submission().publicationMode())
                .isEqualTo(org.pangrova.common.enums.StagePublicationMode.EXACT_VERSIONED);
        assertThat(job.childSubmissionStarted()).isFalse();
        assertThat(job.terminal()).isEmpty();
        assertThat(intent.rows().locators()).hasSize(Math.toIntExact(intent.write().expectedRows()));
        assertThat(db.meta.anchors().current(intent.write().childExecutionId())).isEmpty();
    }
}
