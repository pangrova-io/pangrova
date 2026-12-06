package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.enums.RetainedReadContract;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.MaterializationCapabilities;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.exception.MaterializationException;

import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationSourceReadAdmissionTest {
    @Test
    void retainedSourceTokenDoesNotGrantOrdinaryNativeCtas() {
        for (String connector : new String[] {"lance", "another"}) {
            assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireNumericCtas(
                    source(connector), snapshot(connector, "accepted")))
                    .isInstanceOf(MaterializationException.class)
                    .hasMessageContaining("protected exact retained-source");
        }
        assertThat(MaterializationSourceReadAdmission.requireNumericCtas(source("iceberg"),
                snapshot("iceberg", "123"))).isEqualTo(123L);
        assertThat(MaterializationSourceReadAdmission.requireNumericCtas(source("paimon"),
                snapshot("paimon", "123"))).isEqualTo(123L);
    }

    @Test
    void emptySourceIsNotAnImplicitLatestSelector() {
        for (String connector : new String[] {"iceberg", "paimon"}) {
            assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireSource(
                    source(connector), snapshot(connector, SourceSnapshotRef.EMPTY_TOKEN_PREFIX + "identity")))
                    .isInstanceOf(MaterializationException.class).hasMessageContaining("exact empty-source selection");
        }
    }

    @Test
    void numericSelectorsMustBePositiveAndCanonical() {
        for (String token : new String[] {"0", "-1", "+1", "01", "9223372036854775808"}) {
            assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireNumericCtas(
                    source("iceberg"), snapshot("iceberg", token)))
                    .isInstanceOf(MaterializationException.class);
        }
    }

    @Test
    void sourceSnapshotIdentityAndRetentionAreRequiredForBothPaths() {
        assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireNumericCtas(source("iceberg"),
                snapshot("paimon", "123"))).isInstanceOf(MaterializationException.class)
                .hasMessageContaining("another connector");
        var unpinnable = new SourceSnapshotRef("iceberg", "123", "schema", "policy", Instant.EPOCH, false);
        assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireNumericCtas(source("iceberg"), unpinnable))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("retainable source");
    }

    @Test
    void qualifiedRetainedReadRequiresOwningProviderRecognitionAndPinCapability() {
        var expected = snapshot("iceberg", "exact");
        var source = source("iceberg");
        var qualified = new Provider("iceberg", true, true, true);
        assertThat(MaterializationSourceReadAdmission.supportsOriginalReadContract(source, qualified)).isTrue();
        MaterializationSourceReadAdmission.requireOriginalRetainedCtas(source, expected, qualified);
        // Recognition and ordinary retainability alone do not declare a Native cohort.
        assertThat(MaterializationSourceReadAdmission.supportsOriginalReadContract(source,
                new Provider("iceberg", true, true, false))).isFalse();
        assertThat(MaterializationSourceReadAdmission.supportsOriginalReadContract(source("paimon"),
                new Provider("paimon", true, true, false))).isFalse();
        assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireOriginalRetainedCtas(source, expected,
                new Provider("iceberg", false, true, true))).isInstanceOf(MaterializationException.class);
        assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireOriginalRetainedCtas(source, expected,
                new Provider("iceberg", true, false, true))).isInstanceOf(MaterializationException.class);
        assertThatThrownBy(() -> MaterializationSourceReadAdmission.requireOriginalRetainedCtas(source, expected,
                new Provider("paimon", true, true, false))).isInstanceOf(MaterializationException.class)
                .hasMessageContaining("does not own source");
    }

    private static SourceRef source(String connector) {
        return new SourceRef(connector, "lake", "db", "source");
    }

    private static SourceSnapshotRef snapshot(String connector, String token) {
        return new SourceSnapshotRef(connector, token, "schema", "policy", Instant.EPOCH, true);
    }

    private record Provider(String connectorId, boolean canPin, boolean recognizes, boolean declaresContract)
            implements SourceProvider {
        @Override
        public Optional<RetainedReadContract> originalRetainedReadContract() {
            return declaresContract ? Optional.of(RetainedReadContract.ORIGINAL_ICEBERG_ROLE_HOLDS_V1)
                    : SourceProvider.super.originalRetainedReadContract();
        }

        @Override
        public MaterializationCapabilities capabilities(SourceRef source) {
            return new MaterializationCapabilities(MaterializationCapabilities.CURRENT_VERSION,
                    canPin, false, false, false, false, false, false, false);
        }

        @Override
        public boolean recognizesExactReadToken(SourceSnapshotRef snapshot) {
            return recognizes;
        }

        @Override
        public SourceSnapshotRef describe(SourceRef source, String tenant, String token, String policy) {
            throw new UnsupportedOperationException();
        }

        @Override
        public PinnedSource pin(SourceRef source, String tenant, SourceSnapshotRef expected, String pinOwner) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ChangeSetPlan changeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ChangeProof verify(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void unpin(PinnedSource pinned) {
            throw new UnsupportedOperationException();
        }
    }
}
