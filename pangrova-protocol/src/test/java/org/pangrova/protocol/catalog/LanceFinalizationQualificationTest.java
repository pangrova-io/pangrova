package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationQualificationTest {
    private static final String ACCEPTANCE = "a".repeat(64);
    private static final String INVENTORY = "b".repeat(64);

    @Test
    void onlyTheIndependentlyAcceptedS3RoleAndCohortAreUsable() {
        var producer = LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of(LanceFinalizationQualification.COHORT), ACCEPTANCE, INVENTORY);
        producer.requireRole(LanceFinalizationRole.PRODUCER);
        assertThat(producer.nativeInventorySha256()).isEqualTo(INVENTORY);
        assertThatThrownBy(() -> producer.requireRole(LanceFinalizationRole.OBSERVER)).hasMessageContaining("another release role");
        assertThatThrownBy(() -> LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of("LANCE15:OSS:ORDINARY:COMPACT:FINALIZATION_V1"), ACCEPTANCE, INVENTORY))
                .hasMessageContaining("original Lance S3");
        assertThatThrownBy(() -> LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of(LanceFinalizationQualification.COHORT, "LANCE"), ACCEPTANCE, INVENTORY))
                .hasMessageContaining("original Lance S3");
    }
}
