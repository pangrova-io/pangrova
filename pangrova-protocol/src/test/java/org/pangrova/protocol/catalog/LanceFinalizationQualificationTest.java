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
    void onlyOneIndependentlyAcceptedProviderAndRoleAreUsable() {
        var producer = LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of(LanceFinalizationQualification.COHORT), ACCEPTANCE, INVENTORY);
        producer.requireRole(LanceFinalizationRole.PRODUCER);
        assertThat(producer.nativeInventorySha256()).isEqualTo(INVENTORY);
        assertThatThrownBy(() -> producer.requireRole(LanceFinalizationRole.OBSERVER)).hasMessageContaining("another release role");
        var ossProducer = LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of(LanceFinalizationQualification.OSS_COHORT), ACCEPTANCE, INVENTORY);
        ossProducer.requireStorage("oss://bucket/warehouse/table");
        assertThatThrownBy(() -> ossProducer.requireStorage("s3://bucket/warehouse/table"))
                .hasMessageContaining("original accepted cohort");
        assertThatThrownBy(() -> LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of(LanceFinalizationQualification.COHORT, LanceFinalizationQualification.OSS_COHORT),
                ACCEPTANCE, INVENTORY)).hasMessageContaining("original Lance S3");
        assertThatThrownBy(() -> LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of(LanceFinalizationQualification.COHORT, "LANCE"), ACCEPTANCE, INVENTORY))
                .hasMessageContaining("original Lance S3");
    }

    @Test
    void indexedCohortCannotBeUsedAsOrdinaryReleaseEvidence() {
        var signed = Set.of(LanceFinalizationQualification.BTREE_S3_COHORT);
        var indexed = LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                signed, ACCEPTANCE, INVENTORY);
        assertThat(indexed.indexed()).isTrue();
        indexed.requireStorage("s3://bucket/warehouse/table");
        assertThatThrownBy(() -> LanceFinalizationQualification.verifiedProvider(signed))
                .hasMessageContaining("original Lance S3");
        assertThatThrownBy(() -> LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of(LanceFinalizationQualification.COHORT, LanceFinalizationQualification.BTREE_S3_COHORT),
                ACCEPTANCE, INVENTORY)).hasMessageContaining("original Lance S3");
    }

    @Test
    void signedS3PlanningAndFinalizationCannotOperateOnAnOssSource() {
        var planner = LanceRecordedPlanningQualification.fromVerifiedCohorts(
                Set.of(LanceRecordedPlanningQualification.COHORT), ACCEPTANCE, INVENTORY);
        var producer = LanceFinalizationQualification.fromVerifiedCohorts(LanceFinalizationRole.PRODUCER,
                Set.of(LanceFinalizationQualification.COHORT), ACCEPTANCE, INVENTORY);
        planner.requireStorage("s3://bucket/warehouse/table");
        producer.requireStorage("s3://bucket/warehouse/table");
        assertThatThrownBy(() -> planner.requireStorage("oss://bucket/warehouse/table"))
                .hasMessageContaining("original accepted cohort");
        assertThatThrownBy(() -> producer.requireStorage("oss://bucket/warehouse/table"))
                .hasMessageContaining("original accepted cohort");
    }
}
