package org.pangrova.persistence.ai.postgresql.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetPhysicalMemberSpoolTest {
    @Test
    void durableRootAndLocalSegmentBudgetsAreIndependent() {
        String sha = "d".repeat(64);
        var header = new DatasetPhysicalManifest.Header(sha, sha, sha, 500_000);
        assertThat(header.memberCount()).isEqualTo(DatasetPhysicalManifest.MAX_ROOT_MEMBERS);
        assertThat(DatasetPhysicalManifest.MAX_MEMBERS).isEqualTo(100_000);
        assertThat(DatasetPhysicalManifest.MAX_PLAN_BYTES).isEqualTo(64L * 1024 * 1024);
        assertThatThrownBy(() -> new DatasetPhysicalManifest.Header(sha, sha, sha, 500_001))
                .isInstanceOf(IllegalArgumentException.class);
        var fixture = fixture();
        assertThatThrownBy(() -> new DatasetPhysicalManifest.Verification(header, fixture.version(), sha))
                .hasMessageContaining("in-memory verification");
    }

    @Test
    void rollsByteBoundedSegmentsWithoutChangingMemberSequence() {
        var fixture = fixture();
        final int count = 1500;
        // Each canonical descriptor is about 20 KiB. Retained UTF-16 cost is much
        // larger than the encoded binary spool, so the original 64 MiB cost limit rolls a segment.
        try (var spool = DatasetPhysicalMemberSpool.open()) {
            spool.capture(consumer -> {
                for (int index = 0; index < count; index++) {
                    consumer.accept(fixture.member(index, 20_000));
                }
            }, fixture.verifier());
            assertThat(spool.segmentCount()).isGreaterThan(1);
            var expected = new java.util.concurrent.atomic.AtomicInteger();
            spool.visit(member -> assertThat(member.memberId())
                    .isEqualTo(fixture.member(expected.getAndIncrement(), 20_000).memberId()));
            assertThat(expected.get()).isEqualTo(count);
        }
    }

    @Test
    void replaysTheFullDurableRootWithoutMaterializingItsDescriptors() {
        var fixture = fixture();
        int count = DatasetPhysicalManifest.MAX_ROOT_MEMBERS;
        var captured = Sha256Digests.sha256();
        try (var spool = DatasetPhysicalMemberSpool.open()) {
            spool.capture(consumer -> {
                for (int index = 0; index < count; index++) {
                    var member = fixture.member(index, 1);
                    frameMember(captured, member);
                    consumer.accept(member);
                }
            }, fixture.verifier());
            assertThat(spool.segmentCount()).isGreaterThanOrEqualTo(5);
            var replayed = Sha256Digests.sha256();
            var rows = new AtomicInteger();
            spool.visit(member -> {
                frameMember(replayed, member);
                rows.incrementAndGet();
            });
            assertThat(rows.get()).isEqualTo(count);
            assertThat(replayed.digest()).isEqualTo(captured.digest());
        }
    }

    private static void frameMember(MessageDigest digest, DatasetPhysicalManifest.Member member) {
        Sha256Digests.updateUtf8Frame(digest, member.memberId());
        Sha256Digests.updateUtf8Frame(digest, member.split().dataObjectId());
        Sha256Digests.updateUtf8Frame(digest, member.split().splitSha256());
    }

    @Test
    void captureRetainsTheChannelUntilAllReplaysAreDone() {
        var fixture = fixture();
        var verifier = fixture.verifier();
        var member = fixture.member(0, 9000);
        try (var spool = DatasetPhysicalMemberSpool.open()) {
            spool.capture(consumer -> consumer.accept(member), verifier);
            var ids = new ArrayList<String>();
            spool.visit(item -> ids.add(item.memberId()));
            spool.visit(item -> ids.add(item.memberId()));
            assertThat(ids).containsExactly(member.memberId(), member.memberId());
        }
        try (var spool = DatasetPhysicalMemberSpool.open()) {
            assertThatThrownBy(() -> spool.capture(consumer -> {
                throw new IllegalStateException("enumeration interrupted");
            }, verifier)).hasMessage("enumeration interrupted");
            assertThatThrownBy(() -> spool.capture(consumer -> consumer.accept(member), verifier))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    private static Fixture fixture() {
        var scope = "d".repeat(64);
        var manifest = "a".repeat(64);
        var root = "s3://bucket/table";
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("one")
                .setCatalogRevision(1).setConnectorProvider("iceberg")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        var key = new TrainingDatasetLifecycleStore.Key(new TrainingDatasetId("tenant", "lake", "ml", "samples"), 1);
        var base = JdbcTrainingDatasetLifecycleStoreTest.definition(key);
        var source = new TrainingDatasetLifecycleStore.Source("lake.raw.source", "42", "ICEBERG", "uuid", root, "v1");
        var definition = new TrainingDatasetLifecycleStore.Definition(key, source, base.columns(),
                base.outputSchemaBase64(), base.outputSchemaSha256(), base.retentionUntil(), base.pinOwner(),
                TrainingDatasetReadStrategy.SNAPSHOT, Sha256Digests.sha256Hex(catalog.toByteArray()));
        var version = new TrainingDatasetLifecycleStore.Version(definition, TrainingDatasetState.PUBLISHING,
                TrainingDatasetPinState.PINNED, Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.of(new TrainingDatasetLifecycleStore.SnapshotPublication(manifest, "source", Instant.EPOCH)));
        return new Fixture(version, scope, manifest, root, catalog, source);
    }

    private record Fixture(TrainingDatasetLifecycleStore.Version version, String scope, String manifest, String root,
            CatalogExecutionBinding catalog, TrainingDatasetLifecycleStore.Source source) {
        DatasetPhysicalManifest.MemberVerifier verifier() {
            return new DatasetPhysicalManifest.MemberVerifier(version, scope);
        }

        DatasetPhysicalManifest.Member member(int index, int payloadBytes) {
            return JdbcDatasetSourceHoldsTest.streamedMember(index, payloadBytes, catalog, root, source,
                    manifest, scope);
        }
    }
}
