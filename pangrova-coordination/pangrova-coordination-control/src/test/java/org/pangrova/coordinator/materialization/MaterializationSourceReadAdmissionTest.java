package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import java.time.Instant;
import org.pangrova.materialization.api.exception.MaterializationException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationSourceReadAdmissionTest {
    @Test
    void exactRetainedLanceOwnerDoesNotGrantUnprotectedNativeCtas() {
        assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireNativeCtas(
                new SourceRef("lance", "lake", "db", "source"), snapshot("lance", "accepted")))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("protected exact accepted-source");
        MaterializationSourceReadAdmission.requireNativeCtas(new SourceRef("iceberg", "lake", "db", "source"),
                snapshot("iceberg", "123"));
        MaterializationSourceReadAdmission.requireNativeCtas(new SourceRef("paimon", "lake", "db", "source"),
                snapshot("paimon", "123"));
    }

    @Test
    void emptySourceIsNotAnImplicitLatestSelector() {
        for (String connector : new String[] {"iceberg", "paimon"}) {
            assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireNativeCtas(
                    new SourceRef(connector, "lake", "db", "source"),
                    snapshot(connector, SourceSnapshotRef.EMPTY_TOKEN_PREFIX + "identity")))
                    .isInstanceOf(MaterializationException.class).hasMessageContaining("exact empty-source selection");
        }
    }

    private static SourceSnapshotRef snapshot(String connector, String token) {
        return new SourceSnapshotRef(connector, token, "schema", "policy", Instant.EPOCH, true);
    }
}
