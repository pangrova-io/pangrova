package org.pangrova.persistence.query.api.commit;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WriteCommitEntryTest {

    private static org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt() {
        return new org.pangrova.connector.api.commit.WriteAuthorizationReceipt(new byte[]{1},
                new org.pangrova.connector.api.commit.WriteDeclarationSnapshot(
                        new org.pangrova.connector.api.metadata.table.QualifiedTableName("fixture", "schema", "table"),
                        "0".repeat(64), "0".repeat(64), false));
    }

    private static final byte[] WRITE_BINDING = {42};

    @Test
    void entryRejectsFingerprintThatDoesNotMatchPayload() {
        assertThatThrownBy(() -> new WriteCommitEntry(
                "q1",
                "iceberg",
                "sales.orders",
                WriteCommitState.PENDING,
                1L,
                List.of(new byte[]{1}),
                "OVERWRITE",
                "0".repeat(64),
                "tenant-a",
                "alice",
                receipt(),
                10L,
                WRITE_BINDING,
                "0".repeat(64),
                null,
                null,
                0L,
                null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not match");
    }

    @Test
    void entryKeepsAnImmutableCopyOfTheExactWorkerBinding() {
        byte[] binding = {42};
        List<byte[]> fragments = List.of(new byte[]{1});
        String fingerprint = WriteCommitFingerprint.compute(
                new WriteCommitFingerprint.Intent(
                        "q1",
                        "tenant-a",
                        "iceberg",
                        "sales.orders",
                        "OVERWRITE",
                        10L,
                        binding,
                        "alice",
                        receipt(), null),
                fragments);
        WriteCommitEntry entry = new WriteCommitEntry(
                "q1",
                "iceberg",
                "sales.orders",
                WriteCommitState.PENDING,
                1L,
                fragments,
                "OVERWRITE",
                fingerprint,
                "tenant-a",
                "alice",
                receipt(),
                10L,
                binding,
                fingerprint,
                null,
                null,
                0L,
                null, null, null);

        binding[0] = 99;
        entry.writeOutputBinding()[0] = 88;

        assertThat(entry.writeOutputBinding()).containsExactly((byte) 42);
    }

    private static String fingerprint(List<byte[]> fragments) {
        return WriteCommitFingerprint.compute(
                new WriteCommitFingerprint.Intent(
                        "q1",
                        "tenant-a",
                        "iceberg",
                        "sales.orders",
                        "OVERWRITE",
                        10L,
                        WRITE_BINDING,
                        "alice",
                        receipt(), null),
                fragments);
    }

    @Test
    void publicationEvidenceCannotReplaceAnExistingIdentityOrChangeFingerprint() {
        var fragments = List.of(new byte[]{1});
        String fingerprint = fingerprint(fragments);
        var intent = new WriteCommitEntry(
                "q1",
                "iceberg",
                "sales.orders",
                WriteCommitState.PENDING,
                1L,
                fragments,
                "OVERWRITE",
                fingerprint,
                "tenant-a",
                "alice",
                receipt(),
                10L,
                WRITE_BINDING,
                fingerprint,
                null,
                null,
                0L,
                null, null, null);
        var publication = new org.pangrova.connector.api.commit.NativeWriteFinalization(
                org.pangrova.connector.api.enums.NativeWriteCommitOutcome.COMMITTED, 11, new byte[32]);
        var published = intent.withPublication(publication);
        assertThat(published.commitFingerprint()).isEqualTo(intent.commitFingerprint());
        assertThat(published.withPublication(publication).publication()).isEqualTo(publication);
        assertThatThrownBy(() -> published.withPublication(
                new org.pangrova.connector.api.commit.NativeWriteFinalization(
                        publication.outcome(), 12, new byte[32])))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> intent.withPublication(
                new org.pangrova.connector.api.commit.NativeWriteFinalization(
                        org.pangrova.connector.api.enums.NativeWriteCommitOutcome.UNKNOWN, 0, new byte[0])))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> published.withState(WriteCommitState.ABORTED, 2L))
                .isInstanceOf(IllegalArgumentException.class);
        var aborted = intent.withState(WriteCommitState.ABORTED, 2L);
        assertThat(aborted.commitFingerprint()).isEqualTo(intent.commitFingerprint());
        assertThat(aborted.fragments()).singleElement().isEqualTo(new byte[]{1});
        assertThat(aborted.withState(WriteCommitState.ABORTED, 3L).state())
                .isEqualTo(WriteCommitState.ABORTED);
        assertThatThrownBy(() -> aborted.withState(WriteCommitState.PENDING, 3L))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> aborted.withState(WriteCommitState.COMMITTED, 3L))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> aborted.withPublication(publication))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
