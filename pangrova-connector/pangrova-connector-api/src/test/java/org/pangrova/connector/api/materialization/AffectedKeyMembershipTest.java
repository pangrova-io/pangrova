package org.pangrova.connector.api.materialization;

import org.pangrova.connector.api.enums.AffectedKeyScalarType;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AffectedKeyMembershipTest {
    private static final AffectedKeyMembership.Field GROUP =
            new AffectedKeyMembership.Field(2, "group_key", AffectedKeyScalarType.STRING);
    private static final AffectedKeyMembership.Field ID =
            new AffectedKeyMembership.Field(1, "id", AffectedKeyScalarType.LONG);
    private static final SourceRef SOURCE = new SourceRef("iceberg", "lake", "db", "events");
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void typedFieldAndCanonicalValueValidationIsNotPartitionLiteralValidation() {
        assertThat(new AffectedKeyMembership.Value(GROUP, "a'b").canonical()).isEqualTo("a'b");
        assertThatThrownBy(() -> new AffectedKeyMembership.Value(ID, "01"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AffectedKeyMembership.Value(ID, "1.0"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AffectedKeyMembership.Value(
                new AffectedKeyMembership.Field(4, "day", AffectedKeyScalarType.DATE), "2024-02-30"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AffectedKeyMembership(List.of(GROUP, ID), List.of()))
                .hasMessageContaining("increasing IDs");
        assertThatThrownBy(() -> new AffectedKeyMembership(List.of(GROUP), List.of(
                new AffectedKeyMembership.Key(List.of(new AffectedKeyMembership.Value(ID, "1"))))))
                .hasMessageContaining("ordered fields");
        assertThatThrownBy(() -> new AffectedKeyMembership(List.of(GROUP), List.of(key("b"), key("a"))))
                .hasMessageContaining("unique");
        assertThatThrownBy(() -> new AffectedKeyMembership(List.of(GROUP), List.of(key("a"), key("a"))))
                .hasMessageContaining("unique");
    }

    @Test
    void canonicalDigestDistinguishesNullTenantEndpointsAndMembership() {
        var from = snapshot("exact-from");
        var to = snapshot("exact-to");
        var nullGroup = new AffectedKeyMembership(List.of(GROUP), List.of(key(null)));
        var textGroup = new AffectedKeyMembership(List.of(GROUP), List.of(key("null")));
        String digest = nullGroup.fingerprint(SOURCE, "tenant", from, to);
        assertThat(digest).matches("[0-9a-f]{64}");
        assertThat(textGroup.fingerprint(SOURCE, "tenant", from, to)).isNotEqualTo(digest);
        assertThat(nullGroup.fingerprint(SOURCE, "other", from, to)).isNotEqualTo(digest);
        assertThat(nullGroup.fingerprint(SOURCE, "tenant", from, snapshot("different"))).isNotEqualTo(digest);
        assertThat(AffectedKeyMembership.verificationFingerprint(digest)).isNotEqualTo(digest);
        String cdc = nullGroup.fingerprint(ChangeSetMode.CDC, SOURCE, "tenant", from, to);
        assertThat(cdc).isNotEqualTo(digest);
        assertThat(cdc).isEqualTo(nullGroup.fingerprint(ChangeSetMode.CDC, SOURCE, "tenant", from, to));
        assertThat(AffectedKeyMembership.verificationFingerprint(ChangeSetMode.CDC, cdc))
                .isNotEqualTo(AffectedKeyMembership.verificationFingerprint(cdc));
        assertThat(new AffectedKeyMembership(List.of(GROUP), List.of()).keys()).isEmpty();
    }

    @Test
    void oldModeConstructorsCannotConfusePartitionAndAffectedKeyContracts() {
        var from = snapshot("exact-from");
        var to = snapshot("exact-to");
        var legacy = new ChangeSetPlan(SOURCE, from, to, ChangeSetMode.APPEND_ONLY, "legacy", NOW, List.of());
        assertThat(legacy.affectedKeys()).isEmpty();
        var unsupportedLegacy = new ChangeSetPlan(SOURCE, from, to, ChangeSetMode.AFFECTED_KEY,
                "missing", NOW, List.of());
        assertThat(unsupportedLegacy.affectedKeys()).isEmpty();
        var membership = new AffectedKeyMembership(List.of(GROUP), List.of());
        var cdc = new ChangeSetPlan(SOURCE, from, to, ChangeSetMode.CDC, "private", NOW, List.of(),
                Optional.of(membership));
        assertThat(cdc.affectedKeys()).contains(membership);
        assertThatThrownBy(() -> new ChangeSetPlan(SOURCE, from, to, ChangeSetMode.PARTITION_REPLACE,
                "wrong-mode", NOW, List.of(), Optional.of(membership)))
                .hasMessageContaining("only affected-key mode");
    }

    private static AffectedKeyMembership.Key key(String value) {
        return new AffectedKeyMembership.Key(List.of(new AffectedKeyMembership.Value(GROUP, value)));
    }

    private static SourceSnapshotRef snapshot(String token) {
        return new SourceSnapshotRef("iceberg", token, "schema", "policy", NOW, true);
    }
}
