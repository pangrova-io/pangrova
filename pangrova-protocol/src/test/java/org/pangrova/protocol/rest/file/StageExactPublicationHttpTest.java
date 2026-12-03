package org.pangrova.protocol.rest.file;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageExactPublicationHttpTest {
    @Test
    void originalCandidateAndSelectedRevisionRequireTheSameCanonicalScopeAndSize() {
        String scope = "a".repeat(64);
        String tenant = "b".repeat(64);
        String content = "c".repeat(64);
        UUID id = UUID.randomUUID();
        var target = new ExactObjectRevision.Target(StorageType.OSS, scope, "isolated/object", 7);
        var request = new StageExactPublicationHttp.Content("d".repeat(64), tenant, content, 7,
                scope, "application/octet-stream");
        var candidate = new StageExactPublicationHttp.Candidate(id, request, target);
        var revision = target.acknowledged("original-version");
        var selected = new StageExactPublicationHttp.Selected(id, tenant, content, 7, scope, revision);
        assertThat(candidate.target()).isEqualTo(target);
        assertThat(selected.revision()).isEqualTo(revision);
        assertThatThrownBy(() -> new StageExactPublicationHttp.Selected(id, tenant, content, 8, scope, revision))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StageExactPublicationHttp.Selected(id, tenant, content, 7,
                "e".repeat(64), revision)).isInstanceOf(IllegalArgumentException.class);
    }
}
