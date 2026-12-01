package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.materialization.api.exception.MaterializationException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationSourceReadAdmissionTest {
    @Test
    void exactRetainedLanceOwnerDoesNotGrantUnprotectedNativeCtas() {
        assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireNativeCtas(
                new SourceRef("lance", "lake", "db", "source")))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("protected exact accepted-source");
        MaterializationSourceReadAdmission.requireNativeCtas(new SourceRef("iceberg", "lake", "db", "source"));
        MaterializationSourceReadAdmission.requireNativeCtas(new SourceRef("paimon", "lake", "db", "source"));
    }
}
