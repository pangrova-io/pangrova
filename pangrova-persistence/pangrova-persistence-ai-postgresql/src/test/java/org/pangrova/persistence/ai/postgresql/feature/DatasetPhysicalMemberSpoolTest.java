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

import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetPhysicalMemberSpoolTest {
    @Test
    void captureRetainsTheChannelUntilAllReplaysAreDone() {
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
        var verifier = new DatasetPhysicalManifest.MemberVerifier(version, scope);
        var member = JdbcDatasetSourceHoldsTest.streamedMember(0, 9000, catalog, root, source, manifest, scope);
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
}
