package org.pangrova.testing.integration.control.file;

import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.ByteArrayInputStream;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public final class StageDisplacedEvidenceAssertions {
    private StageDisplacedEvidenceAssertions() {}

    static void verifyProviderRetirement(MetaExactIssuer db, MetaExactIssuer.Attempt bound,
            ObjectStoreAccessor accessor, ObjectLocation destination, UUID winner) throws Exception {
        var manifest = bound.manifest();
        var store = bound.store();
        var actor = MetaExactIssuer.USER;
        bound.jobs().cancel(manifest.importId(), manifest.tenantId(), actor);
        assertThat(store.abort(manifest.importId(), manifest.sha256(), actor, bound.owner()).aborted()).isTrue();
        var terminal = org.pangrova.persistence.file.api.importing.enums.StageImportTerminal.ABORTED;
        assertThat(bound.jobs().finish(manifest.importId(), terminal, bound.owner()).terminal()).contains(terminal);
        var owner = db.replace(bound);
        var id = store.requireDisplacedCandidate(manifest, bound.request().sourceSha256(), actor, owner);
        var displaced = store.inspectDisplacedVersion(manifest.importId(), manifest.sha256(), id,
                actor, owner).orElseThrow();
        var evidence = db.meta.exactEvidence(destination, bound.request(), owner);
        assertThat(evidence.winner().publicationId()).isEqualTo(winner);
        assertThat(displaced.retainedWinner()).isEqualTo(winner);
        assertThat(displaced.candidate()).isNotEqualTo(winner);
        assertThat(store.inspectDisplacedVersion(manifest.importId(), manifest.sha256(), winner, actor, owner))
                .isEmpty();
        var retained = evidence.winner().revision();
        var revision = evidence.candidate();
        assertThat(displaced.revision()).isEqualTo(revision);
        String digest = displaced.contentSha256();
        var reclaimer = new org.pangrova.coordinator.file.importing.StageDisplacedObjectRetirement(store,
                installed -> assertThat(installed).isEqualTo(destination));
        var replacement = accessor.putReservedRevision(destination,
                destination.requireRevisionPath(revision.provider(), revision),
                new ByteArrayInputStream(new byte[]{99}), 1, null);
        assertThat(replacement.versionId()).isNotEqualTo(revision.versionId());
        assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(destination, revision,
                digest, () -> { throw new IllegalStateException("Retirement owner changed"); }))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Retirement owner changed");
        assertThat(accessor.statRevision(destination, revision).size()).isEqualTo(revision.sizeBytes());
        assertThatThrownBy(() -> reclaimer.reclaim(manifest, id, actor, bound.owner(), destination, accessor))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        var first = reclaimer.reclaim(manifest, id, actor, owner, destination, accessor).orElseThrow();
        assertThat(first.revision()).isEqualTo(revision);
        assertThat(first.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
        var retry = reclaimer.reclaim(manifest, id, actor, owner, destination, accessor).orElseThrow();
        assertThat(retry.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
        assertThat(accessor.statRevision(destination, replacement).size()).isOne();
        assertThat(accessor.statRevision(destination, retained).size()).isEqualTo(retained.sizeBytes());
        assertThat(db.meta.anchors().yield(owner)).isTrue();
    }
}
