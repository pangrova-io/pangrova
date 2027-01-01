package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationGroupedMembershipTest {
    private static final UUID BASE = new UUID(5, 9);
    private static final UUID SOURCE = new UUID(3, 4);
    private static final MaterializationGroupedMembership.Field REGION =
            new MaterializationGroupedMembership.Field(7, "region", MaterializationGroupedMembership.Scalar.STRING);
    private static final MaterializationGroupedMembership.Field BUCKET =
            new MaterializationGroupedMembership.Field(9, "bucket", MaterializationGroupedMembership.Scalar.LONG);

    @Test
    void exactSectionRoundTripsThroughTaskAndEvidenceFraming() throws Exception {
        var original = create(ChangeSetMode.AFFECTED_KEY, List.of(REGION, BUCKET),
                List.of(values(null, "2"), values("eu", "3")));
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            original.write(out);
            out.writeInt(0x5A5A);
        }
        assertThat(Byte.toUnsignedInt(bytes.toByteArray()[0])).isEqualTo(MaterializationGroupedMembership.MARKER);
        assertThat(bytes.size()).isEqualTo(original.sectionLength() + 4);
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            assertThat(MaterializationGroupedMembership.read(in)).isEqualTo(original);
            assertThat(in.readInt()).isEqualTo(0x5A5A);
        }
        var buffer = ByteBuffer.wrap(bytes.toByteArray());
        assertThat(MaterializationGroupedMembership.read(buffer)).isEqualTo(original);
        assertThat(buffer.getInt()).isEqualTo(0x5A5A);
        // The exact tuples bind the Meta-owned commitment, not a caller label.
        original.requireDigest(ChangeSetMode.AFFECTED_KEY, BASE, 17, 23, "tenant", "lake", "raw", "items", SOURCE);
        assertThat(original.sha256()).hasSize(32);
        assertThat(original.sha256()).isNotEqualTo(new byte[32]);
    }

    @Test
    void foreignKindEndpointOrTenantNeverReusesTheSameCommitment() {
        var value = create(ChangeSetMode.CDC, List.of(REGION), List.of(values("eu")));
        for (var run : List.of(
                (Runnable) () -> value.requireDigest(ChangeSetMode.AFFECTED_KEY, BASE, 17, 23, "tenant", "lake", "raw", "items", SOURCE),
                (Runnable) () -> value.requireDigest(ChangeSetMode.CDC, new UUID(5, 10), 17, 23, "tenant", "lake", "raw", "items", SOURCE),
                (Runnable) () -> value.requireDigest(ChangeSetMode.CDC, BASE, 18, 23, "tenant", "lake", "raw", "items", SOURCE),
                (Runnable) () -> value.requireDigest(ChangeSetMode.CDC, BASE, 17, 24, "tenant", "lake", "raw", "items", SOURCE),
                (Runnable) () -> value.requireDigest(ChangeSetMode.CDC, BASE, 17, 23, "other", "lake", "raw", "items", SOURCE),
                (Runnable) () -> value.requireDigest(ChangeSetMode.CDC, BASE, 17, 23, "tenant", "lake", "raw", "events", SOURCE),
                (Runnable) () -> value.requireDigest(ChangeSetMode.CDC, BASE, 17, 23, "tenant", "lake", "raw", "items", new UUID(3, 5)))) {
            assertThatThrownBy(run::run).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(create(ChangeSetMode.AFFECTED_KEY, List.of(REGION), List.of(values("eu"))).sha256())
                .isNotEqualTo(create(ChangeSetMode.CDC, List.of(REGION), List.of(values("eu"))).sha256());
    }

    @Test
    void nonCanonicalOrUnorderedMembershipIsRejectedBeforeSigning() throws Exception {
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(REGION), List.of(values("eu\u0000"))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(REGION),
                List.of(values("x".repeat(4097)))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(BUCKET), List.of(values("02"))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(REGION), List.of(values("eu", null))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(REGION),
                List.of(values("eu"), values("eu")))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(REGION),
                List.of(values("z"), values("a")))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(REGION),
                List.of(values("a"), java.util.Collections.singletonList(null)))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(), List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY,
                List.of(new MaterializationGroupedMembership.Field(0, "region", MaterializationGroupedMembership.Scalar.STRING)),
                List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(ChangeSetMode.AFFECTED_KEY, List.of(BUCKET, REGION), List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        // A truncated section never decodes into a usable membership.
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            create(ChangeSetMode.AFFECTED_KEY, List.of(REGION), List.of(values("eu"))).write(out);
        }
        var truncated = java.util.Arrays.copyOf(bytes.toByteArray(), bytes.size() - 1);
        try (var in = new DataInputStream(new ByteArrayInputStream(truncated))) {
            assertThatThrownBy(() -> MaterializationGroupedMembership.read(in))
                    .isInstanceOf(RuntimeException.class);
        }
        assertThatThrownBy(() -> MaterializationGroupedMembership.read(ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void onlyKeyedKindsCarryGroupedMembership() {
        assertThat(MaterializationGroupedMembership.grouped(ChangeSetMode.AFFECTED_KEY)).isTrue();
        assertThat(MaterializationGroupedMembership.grouped(ChangeSetMode.CDC)).isTrue();
        assertThat(MaterializationGroupedMembership.grouped(ChangeSetMode.APPEND_ONLY)).isFalse();
        assertThat(MaterializationGroupedMembership.grouped(ChangeSetMode.PARTITION_REPLACE)).isFalse();
        assertThat(MaterializationGroupedMembership.modeTag(ChangeSetMode.AFFECTED_KEY)).isEqualTo(3);
        assertThat(MaterializationGroupedMembership.modeTag(ChangeSetMode.CDC)).isEqualTo(4);
    }

    private static MaterializationGroupedMembership create(ChangeSetMode mode,
            List<MaterializationGroupedMembership.Field> fields, List<List<String>> keys) {
        return MaterializationGroupedMembership.create(mode, BASE, 17, 23, "tenant", "lake", "raw", "items", SOURCE,
                fields, keys);
    }

    private static List<String> values(String... values) {
        var list = new java.util.ArrayList<String>(values.length);
        Collections.addAll(list, values);
        return list;
    }
}
