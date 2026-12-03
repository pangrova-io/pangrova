package org.pangrova.persistence.query.api.commit;

import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;

import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.common.file.CopyFileCommitClaim;

class WriteCommitFingerprintTest {

    private static org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt() {
        return new org.pangrova.connector.api.commit.WriteAuthorizationReceipt(new byte[]{1},
                new org.pangrova.connector.api.commit.WriteDeclarationSnapshot(
                        new org.pangrova.connector.api.metadata.table.QualifiedTableName("fixture", "schema", "table"),
                        "0".repeat(64), "0".repeat(64), false));
    }

    private static final byte[] WRITE_BINDING = {42};

    @Test
    void fragmentArrivalOrderDoesNotChangeCommitIdentity() {
        byte[] first = {1, 2, 3};
        byte[] second = {4, 5, 6};

        String left = fingerprint(List.of(first, second));
        String right = fingerprint(List.of(second, first));

        assertThat(left).isEqualTo(right).hasSize(64);
    }

    @Test
    void ordinaryAndCopyWritesUseOneCanonicalFingerprintWithDistinctClaimPresence() {
        var fragments = List.of(new byte[]{1});
        String ordinary = insertFingerprint(null, fragments);
        var binding = new CopyFileCommitClaim("a".repeat(64), 0,
                "b".repeat(64), "00000000-0000-0000-0000-000000000001");
        String copy = insertFingerprint(binding, fragments);

        assertThat(copy).hasSize(64).isNotEqualTo(ordinary);
        assertThat(insertFingerprint(binding, fragments)).isEqualTo(copy);
        assertThat(insertFingerprint(new CopyFileCommitClaim(binding.fileKey(), 1,
                binding.claimDigest(), binding.tableUuid()), fragments)).isNotEqualTo(copy);
        assertThat(insertFingerprint(new CopyFileCommitClaim(binding.fileKey(), 0,
                "c".repeat(64), binding.tableUuid()), fragments)).isNotEqualTo(copy);
    }

    @Test
    void tenantSnapshotAndPayloadAreBoundIntoIdentity() {
        String baseline = fingerprint(List.of(new byte[]{1}));

        assertThat(WriteCommitFingerprint.compute(
                new org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.Intent(
                        "q1",
                        "tenant-b",
                        "iceberg",
                        "sales.orders",
                        "OVERWRITE",
                        10L,
                        WRITE_BINDING,
                        "alice",
                        receipt(), null),
                List.of(new byte[]{1})))
                .isNotEqualTo(baseline);
        assertThat(WriteCommitFingerprint.compute(
                new org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.Intent(
                        "q1",
                        "tenant-a",
                        "iceberg",
                        "sales.orders",
                        "OVERWRITE",
                        11L,
                        WRITE_BINDING,
                        "alice",
                        receipt(), null),
                List.of(new byte[]{1})))
                .isNotEqualTo(baseline);
        assertThat(WriteCommitFingerprint.compute(
                new org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.Intent(
                        "q1",
                        "tenant-a",
                        "iceberg",
                        "sales.orders",
                        "OVERWRITE",
                        10L,
                        new byte[]{43},
                        "alice",
                        receipt(), null),
                List.of(new byte[]{1})))
                .isNotEqualTo(baseline);
        assertThat(fingerprint(List.of(new byte[]{2}))).isNotEqualTo(baseline);
    }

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
                new org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.Intent(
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
                new org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.Intent(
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

    private static String insertFingerprint(CopyFileCommitClaim binding, List<byte[]> fragments) {
        return WriteCommitFingerprint.compute(
                new WriteCommitFingerprint.Intent("q1", "tenant-a", "iceberg", "sales.orders",
                        "INSERT", 10L, WRITE_BINDING, "alice",
                        receipt(), binding), fragments);
    }

    @Test
    void cdcIdentityIsCanonicalAndBindsEverySourceCoordinate() {
        List<byte[]> fragments = List.of(new byte[]{1});
        CdcSourceCommitIdentity.OffsetRange first = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 20);
        CdcSourceCommitIdentity.OffsetRange second = new CdcSourceCommitIdentity.OffsetRange("orders", 1, 30, 40);
        CdcSourceCommitIdentity reordered = new CdcSourceCommitIdentity("stream-1", "epoch-1",
                List.of(second, first), Optional.empty(), Optional.empty(), Optional.empty());
        CdcSourceCommitIdentity canonical = new CdcSourceCommitIdentity("stream-1", "epoch-1",
                List.of(first, second), Optional.empty(), Optional.empty(), Optional.empty());

        String baseline = cdcFingerprint(canonical, fragments);
        assertThat(baseline).isEqualTo("0c6d6be5bf129bc88fcc71edbc415c12ab78be12da8dd49b9789e8fac25ff9cb")
                .isEqualTo(cdcFingerprint(reordered, fragments))
                .isNotEqualTo(fingerprint(fragments));
        assertThat(cdcFingerprint(new CdcSourceCommitIdentity("stream-2", "epoch-1",
                List.of(first), Optional.empty(), Optional.empty(), Optional.empty()), fragments)).isNotEqualTo(baseline);
        assertThat(cdcFingerprint(new CdcSourceCommitIdentity("stream-1", "epoch-2",
                List.of(first), Optional.empty(), Optional.empty(), Optional.empty()), fragments)).isNotEqualTo(baseline);
        assertThat(cdcFingerprint(new CdcSourceCommitIdentity("stream-1", "epoch-1",
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 21)), Optional.empty(), Optional.empty(), Optional.empty()), fragments))
                .isNotEqualTo(baseline);
        assertThat(reordered.ranges()).containsExactly(first, second);
    }

    @Test
    void cdcIdentityRejectsOverlappingRangesOnOnePartition() {
        CdcSourceCommitIdentity.OffsetRange first = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 20);
        CdcSourceCommitIdentity.OffsetRange overlapping = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 19, 30);
        CdcSourceCommitIdentity.OffsetRange adjacent = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 20, 30);

        assertThatThrownBy(() -> new CdcSourceCommitIdentity("stream-1", "epoch-1",
                List.of(first, overlapping), Optional.empty(), Optional.empty(), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatCode(() -> new CdcSourceCommitIdentity("stream-1", "epoch-1",
                List.of(first, adjacent), Optional.empty(), Optional.empty(), Optional.empty())).doesNotThrowAnyException();
    }

    @Test
    void observedEventTimeHasDistinctCanonicalTranscriptAndExactMembership() {
        var first = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 20);
        var second = new CdcSourceCommitIdentity.OffsetRange("orders", 1, 30, 40);
        var at = Instant.ofEpochSecond(-1, 123_456_789);
        var known = new CdcCommitEventTimeEvidence.RangeEvidence(first, 2, 0, 3, 1,
                Optional.of(at), Optional.of(at.plusNanos(2)));
        var unknown = new CdcCommitEventTimeEvidence.RangeEvidence(second, 1, 0, 1, 1,
                Optional.empty(), Optional.empty());
        var observations = new CdcCommitEventTimeEvidence("canal-json", List.of(unknown, known));
        var source = new CdcSourceCommitIdentity("stream-1", "epoch-1", List.of(second, first),
                Optional.of(observations), Optional.empty(), Optional.empty());
        List<byte[]> fragments = List.of(new byte[]{1});
        String actual = cdcFingerprint(source, fragments);
        assertThat(actual).isEqualTo("091b14d0863751eca23acc056bdf40851706793c07c4a56a44e88388cf2097b0");
        assertThat(actual).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity(source.streamId(),
                source.sourceEpoch(), source.ranges(), Optional.empty(), Optional.empty(), Optional.empty()), fragments));
        assertThat(actual).isEqualTo(cdcFingerprint(new CdcSourceCommitIdentity(source.streamId(), source.sourceEpoch(),
                List.of(first, second), Optional.of(new CdcCommitEventTimeEvidence("canal-json",
                        List.of(known, unknown))), Optional.empty(), Optional.empty()), fragments));
        assertThat(actual).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity(source.streamId(),
                source.sourceEpoch(), source.ranges(),
                Optional.of(new CdcCommitEventTimeEvidence("maxwell-json", observations.ranges())), Optional.empty(), Optional.empty()), fragments));
        var changed = new CdcCommitEventTimeEvidence.RangeEvidence(first, 2, 0, 3, 1,
                Optional.of(at), Optional.of(at.plusNanos(1)));
        assertThat(actual).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity(source.streamId(),
                source.sourceEpoch(), source.ranges(), Optional.of(new CdcCommitEventTimeEvidence("canal-json",
                        List.of(unknown, changed))), Optional.empty(), Optional.empty()), fragments));
        assertThatThrownBy(() -> new CdcSourceCommitIdentity(source.streamId(), source.sourceEpoch(),
                List.of(first), Optional.of(observations), Optional.empty(), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CdcCommitEventTimeEvidence("canal-json", List.of(known, known)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CdcCommitEventTimeEvidence.RangeEvidence(first, 0, 0, 1, 1,
                Optional.empty(), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void watermarkFingerprintBindsCompleteInventoryAndExplicitLateness() {
        var range = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 1);
        var evidence = new CdcCommitEventTimeEvidence("canal-json", List.of(
                new CdcCommitEventTimeEvidence.RangeEvidence(range, 1, 0, 1, 0,
                        Optional.of(Instant.EPOCH), Optional.of(Instant.EPOCH))));
        var first = new CdcSourceInventory.PartitionExtent("orders", 0, 0, 1);
        var idle = new CdcSourceInventory.PartitionExtent("orders", 1, 0, 0);
        var id = UUID.fromString("00000000-0000-0000-0000-000000000001");
        var inventory = new CdcSourceInventory("fixture", "instance", List.of(first, idle));
        var policy = new CdcWatermarkPolicy(id, Duration.ofSeconds(5), inventory);
        var source = new CdcSourceCommitIdentity("stream-1", "epoch-1", List.of(range), Optional.of(evidence),
                Optional.of(policy), Optional.empty());
        List<byte[]> fragments = List.of(new byte[]{1});
        String actual = cdcFingerprint(source, fragments);
        assertThat(actual).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity(source.streamId(),
                source.sourceEpoch(), source.ranges(), source.eventTimeEvidence(), Optional.empty(), Optional.empty()), fragments));
        var reordered = new CdcSourceInventory("fixture", "instance", List.of(idle, first));
        assertThat(actual).isEqualTo(cdcFingerprint(new CdcSourceCommitIdentity(source.streamId(),
                source.sourceEpoch(), source.ranges(), source.eventTimeEvidence(),
                Optional.of(new CdcWatermarkPolicy(id, Duration.ofSeconds(5), reordered)), Optional.empty()), fragments));
        assertThat(actual).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity(source.streamId(),
                source.sourceEpoch(), source.ranges(), source.eventTimeEvidence(),
                Optional.of(new CdcWatermarkPolicy(id, Duration.ofSeconds(6), inventory)), Optional.empty()), fragments));
        assertThat(actual).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity(source.streamId(),
                source.sourceEpoch(), source.ranges(), source.eventTimeEvidence(),
                Optional.of(new CdcWatermarkPolicy(id, Duration.ofSeconds(5),
                        new CdcSourceInventory("fixture", "instance", List.of(first)))), Optional.empty()), fragments));
    }

    @Test
    void knownPhysicalSourceHasDistinctCanonicalTranscript() {
        var first = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 1);
        var second = new CdcSourceCommitIdentity.OffsetRange("orders", 1, 2, 3);
        var physical = new org.pangrova.common.cdc.CdcSourceIncarnation("kafka", "cluster/topic-id");
        var replaced = new org.pangrova.common.cdc.CdcSourceIncarnation("kafka", "cluster/new-topic-id");
        var known = new CdcSourceCommitIdentity("stream-1", "checkpoint", List.of(second, first),
                Optional.empty(), Optional.empty(), Optional.of(physical));
        List<byte[]> fragments = List.of(new byte[]{1});
        String original = cdcFingerprint(known, fragments);
        assertThat(original).isEqualTo(cdcFingerprint(new CdcSourceCommitIdentity("stream-1", "checkpoint",
                List.of(first, second), Optional.empty(), Optional.empty(), Optional.of(physical)), fragments));
        assertThat(original).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity("stream-1", "checkpoint",
                known.ranges(), Optional.empty(), Optional.empty(), Optional.of(replaced)), fragments));
        assertThat(original).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity("stream-1", "checkpoint",
                known.ranges(), Optional.empty(), Optional.empty(), Optional.empty()), fragments));
        var evidence = new CdcCommitEventTimeEvidence("canal-json", List.of(
                new CdcCommitEventTimeEvidence.RangeEvidence(first, 1, 1, 0, 0,
                        Optional.empty(), Optional.empty()),
                new CdcCommitEventTimeEvidence.RangeEvidence(second, 1, 1, 0, 0,
                        Optional.empty(), Optional.empty())));
        assertThat(original).isNotEqualTo(cdcFingerprint(new CdcSourceCommitIdentity("stream-1", "checkpoint",
                known.ranges(), Optional.of(evidence), Optional.empty(), Optional.of(physical)), fragments));
    }

    private static String cdcFingerprint(CdcSourceCommitIdentity cdcSource, List<byte[]> fragments) {
        return WriteCommitFingerprint.compute(
                new WriteCommitFingerprint.Intent("q1", "tenant-a", "iceberg", "sales.orders",
                        "OVERWRITE", 10L, WRITE_BINDING, "alice",
                        receipt(), null, cdcSource), fragments);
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
