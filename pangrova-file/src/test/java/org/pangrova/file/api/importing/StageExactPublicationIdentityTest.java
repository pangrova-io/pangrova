package org.pangrova.file.api.importing;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.blob.BlobObjectId;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Ordinary canonical Stage scope and original receipt invariants. */
class StageExactPublicationIdentityTest {
    @Test
    void selectedRevisionAndJoinedContentPreserveTheirCanonicalScope() {
        String scope = "a".repeat(64);
        var object = new BlobObjectId("b".repeat(64), "c".repeat(64), 7);
        var content = new StageImportManifest.CopyReceipt("d".repeat(64), object, scope, "application/octet-stream");
        var target = new ExactObjectRevision.Target(StorageType.OSS, scope, "managed/object", object.size());
        var revision = target.acknowledged("original-version");
        UUID publication = UUID.randomUUID();
        var reserved = new StageExactPublication.Reservation(publication, content, "object", target);
        var selected = new StageExactPublication.Selection(publication, object, scope, revision);
        assertThat(reserved.target()).isEqualTo(target);
        assertThat(new StageImportAccess.JoinedExactPublication(content, selected).selected()).isEqualTo(selected);
        assertThatThrownBy(() -> new StageExactPublication.Selection(publication, object, "e".repeat(64), revision))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void originalIssuanceEqualityRemainsValueBased() {
        UUID event = UUID.randomUUID();
        String digest = "a".repeat(64);
        var first = new StageImportAccess.OriginalIssuance(event, digest, new byte[]{1, 2, 3});
        var replay = new StageImportAccess.OriginalIssuance(event, digest, new byte[]{1, 2, 3});
        assertThat(first).isEqualTo(replay).hasSameHashCodeAs(replay);
    }
}
