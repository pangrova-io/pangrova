package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class DatasetPagedMediaAuthoritySubjectTest {
    @Test
    void currentAuthorizationClaimsBindTheSamePrincipalAcrossPagedCalls() {
        var first = new UserIdentity("owner", Set.of("vision", "training"),
                Map.of("tenant_id", "tenant-a", "zone", "private"), Instant.EPOCH);
        var refreshed = new UserIdentity("owner", Set.of("training", "vision"),
                Map.of("zone", "private", "tenant_id", "tenant-a"), Instant.EPOCH.plusSeconds(1));
        String original = TrainingDatasetStatementService.mediaAuthoritySubject(first);
        assertThat(TrainingDatasetStatementService.mediaAuthoritySubject(refreshed)).isEqualTo(original);
        assertThat(TrainingDatasetStatementService.mediaAuthoritySubject(new UserIdentity(
                "owner", Set.of("vision"), first.attributes(), first.authenticatedAt()))).isNotEqualTo(original);
        assertThat(TrainingDatasetStatementService.mediaAuthoritySubject(new UserIdentity(
                "owner", first.groups(), Map.of("tenant_id", "tenant-b"), first.authenticatedAt())))
                .isNotEqualTo(original);
        assertThat(TrainingDatasetStatementService.mediaAuthoritySubject(new UserIdentity(
                "other", first.groups(), first.attributes(), first.authenticatedAt()))).isNotEqualTo(original);
    }
}
