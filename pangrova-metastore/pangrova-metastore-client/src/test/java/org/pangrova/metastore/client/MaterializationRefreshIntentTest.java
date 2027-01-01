package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Source;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationRefreshIntentTest {
    @Test
    void nativeCommitMustReferToTheSameAdmissionAndOrderedSourceHeads() {
        var intent = refresh(1, List.of(7L));
        var request = intent.requestRefresh(ReadRoute.getDefaultInstance(), Instant.ofEpochSecond(100));
        assertThat(request.hasMaterializationRefresh()).isTrue();
        assertThat(HexFormat.of().formatHex(request.getOperationId().toByteArray())).isEqualTo(
                "36d7f04baf3656fdd7af6345190bf5f27e8779debf6389fe719775a7518ca9df");
        assertThat(refresh(2, List.of(7L)).statementSha256()).isNotEqualTo(intent.statementSha256());
        assertThat(refresh(1, List.of(8L)).statementSha256()).isNotEqualTo(intent.statementSha256());
    }

    @Test
    void seedAndRefreshShareAStatementButOnlyRefreshCommitsTheIssuedVersion() throws Exception {
        var original = refresh(1, List.of(7L));
        var seed = seed(original);
        var sha = MessageDigest.getInstance("SHA-256");
        sha.update("PANGROVA-META-MATERIALIZATION-SEED-V17\0".getBytes(StandardCharsets.US_ASCII));
        assertThat(seed.statementSha256()).isEqualTo(HexFormat.of().formatHex(sha.digest(seed.seedBody())))
                .isEqualTo(original.statementSha256());
        var planned = (MaterializationDefinitionClient.Seed) seed.operation();
        assertThat(seed.withMetadata(metadata())).isEqualTo(original);
        var second = seed.withMetadata(new TransferObject(planned.target().acknowledged("second"), planned.digest()));
        var route = ReadRoute.getDefaultInstance();
        var end = Instant.ofEpochSecond(100);
        assertThat(second.statementSha256()).isEqualTo(seed.statementSha256());
        assertThat(second.requestRefresh(route, end).getOperationId())
                .isNotEqualTo(original.requestRefresh(route, end).getOperationId());
        assertThatThrownBy(() -> seed.withMetadata(new TransferObject(metadata().revision(), "ab".repeat(32))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> seed.requestRefresh(route, end)).isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void privatePhasesAreDistinctAndCannotPublishOrUseAnotherTarget() throws Exception {
        var seed = seed(refresh(1, List.of(7L)));
        var route = ReadRoute.getDefaultInstance();
        var end = Instant.ofEpochSecond(100);
        var revision = metadata().revision();
        var started = MaterializationSeedClient.request(route, seed, new SourceObjectTransfer.Start(), end);
        var start = HexFormat.of().formatHex(started.getIntentSha256().toByteArray());
        for (var phase : List.<SourceObjectTransfer.Phase>of(new SourceObjectTransfer.Reserve(),
                new SourceObjectTransfer.Start(), new SourceObjectTransfer.Ack(start, revision),
                new SourceObjectTransfer.Verify(start, revision))) {
            var request = MaterializationSeedClient.request(route, seed, phase, end);
            assertThat(request.hasMaterializationSeed()).isTrue();
            assertThat(request.getMaterializationSeed().getKind()).isEqualTo(66);
            var body = request.getMaterializationSeed().getCanonicalOriginalBody();
            assertThat(body.startsWith(ByteString.copyFrom(seed.seedBody()))).isTrue();
            assertThat(body.byteAt(seed.seedBody().length)).isEqualTo((byte) phase.tag());
            var sha = MessageDigest.getInstance("SHA-256");
            sha.update("PANGROVA-META-MATERIALIZATION-SEED-OP-V17\0".getBytes(StandardCharsets.US_ASCII));
            sha.update(HexFormat.of().parseHex(seed.statementSha256()));
            sha.update((byte) phase.tag());
            assertThat(request.getOperationId()).isEqualTo(ByteString.copyFrom(sha.digest()));
        }
        var changed = new org.pangrova.common.file.ExactObjectRevision(revision.provider(), revision.scopeSha256(),
                "root/gen/metadata/another.json", revision.versionId(), revision.sizeBytes());
        assertThatThrownBy(() -> MaterializationSeedClient.request(
                route, seed, new SourceObjectTransfer.Ack(start, changed), end))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MaterializationSeedClient.request(
                route, seed, new SourceObjectTransfer.Commit(start, revision), end))
                .isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void firstSnapshotIsSignedAndBoundToExactlyOneFirstAppend() {
        requireFirstAppend(org.pangrova.connector.api.enums.ChangeSetMode.APPEND_ONLY, "01");
        requireFirstAppend(org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY, "03");
        requireFirstAppend(org.pangrova.connector.api.enums.ChangeSetMode.CDC, "04");
        assertThatThrownBy(() -> new MaterializationDefinitionClient.FirstSnapshot(
                org.pangrova.connector.api.enums.ChangeSetMode.PARTITION_REPLACE, new UUID(7, 9),
                "53".repeat(32), 73L, "54".repeat(32))).isInstanceOf(StatusRuntimeException.class);
    }

    private void requireFirstAppend(org.pangrova.connector.api.enums.ChangeSetMode mode, String tag) {
        var original = seed(refresh(2, List.of(2L)));
        var first = new MaterializationDefinitionClient.FirstSnapshot(mode, new UUID(7, 9),
                "53".repeat(32), 73L, "54".repeat(32));
        var selected = firstSnapshot(original, first);
        String wire = HexFormat.of().formatHex(selected.seedBody());
        assertThat(wire).isEqualTo(HexFormat.of().formatHex(original.seedBody())
                + "74" + tag + "00000000000000070000000000000009" + "53".repeat(32)
                + "0000000000000049" + "54".repeat(32));
        var committed = selected.withMetadata(metadata());
        assertThat(committed.firstSnapshot()).contains(first);
        assertThat(committed.statementSha256()).isEqualTo(selected.statementSha256())
                .isNotEqualTo(original.statementSha256());
        assertThat(committed.refreshOperationSha256())
                .isNotEqualTo(original.withMetadata(metadata()).refreshOperationSha256());
        var changed = new MaterializationDefinitionClient.FirstSnapshot(mode, new UUID(7, 8),
                first.beforeRetainedUseSha256(), first.targetSnapshot(), first.targetHeadSha256());
        assertThat(firstSnapshot(original, changed).statementSha256()).isNotEqualTo(selected.statementSha256());
        for (var invalid : List.of(refresh(1, List.of(2L)), refresh(2, List.of(1L)), refresh(2, List.of(3L)))) {
            assertThatThrownBy(() -> firstSnapshot(invalid, first)).isInstanceOf(StatusRuntimeException.class);
        }
    }

    private static Intent firstSnapshot(Intent seed, MaterializationDefinitionClient.FirstSnapshot first) {
        return new Intent(seed.owner(), seed.acceptanceSha256(), seed.scope(), seed.name(), seed.catalogIncarnation(),
                seed.catalogRevision(), seed.incarnation(), seed.dynamicTable(), seed.sources(), seed.epoch(),
                seed.operation(), seed.initialLagMillis(), seed.bootstrapCreateSha256(), seed.interval(),
                seed.dependency(), seed.modeChange(), Optional.of(first));
    }

    private static Intent seed(Intent intent) {
        return new Intent(intent.owner(), intent.acceptanceSha256(), intent.scope(), intent.name(),
                intent.catalogIncarnation(), intent.catalogRevision(), intent.incarnation(), intent.dynamicTable(),
                intent.sources(), intent.epoch(), ((Refresh) intent.operation()).seed());
    }

    @Test
    void originalSubjectCannotBeUsedForAnotherWriterOrReplacedTarget() {
        var intent = refresh(1, List.of(7L));
        var physical = ((Refresh) intent.operation()).prepared();
        var scope = new QualityRuleAuthorityClient.Scope("tenant", "alice", 1, "lake", "lake-1",
                physical.namespace(), physical.table(), physical.tableUuid());
        var fingerprint = "19".repeat(32);
        var gate = new WriteQualityRules.Original(intent.owner(), intent.acceptanceSha256(),
                scope, 2, 1, fingerprint);
        assertThat(gate.statementSha256()).isNotEqualTo(intent.statementSha256());
        intent.requireWriteTarget(gate);
        var replacement = new QualityRuleAuthorityClient.Scope("tenant", "alice", 1, "lake", "lake-1",
                physical.namespace(), physical.table(), new UUID(17, 29));
        for (var changed : List.of(
                new WriteQualityRules.Original(intent.owner(), intent.acceptanceSha256(), replacement, 2, 1, fingerprint),
                new WriteQualityRules.Original(intent.owner(), "33".repeat(32), scope, 2, 1, fingerprint),
                new WriteQualityRules.Original(intent.owner(), intent.acceptanceSha256(), scope, 3, 1, fingerprint),
                new WriteQualityRules.Original(intent.owner(), intent.acceptanceSha256(), scope, 2, 2, fingerprint))) {
            assertThatThrownBy(() -> intent.requireWriteTarget(changed)).isInstanceOf(SecurityException.class);
        }
    }

    @Test
    void rejectsIncompleteOrAmbiguousSourceCuts() {
        assertThatThrownBy(() -> refresh(0, List.of(7L))).isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> refresh(1, List.of(0L))).isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> refresh(1, List.of())).isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> refresh(1, List.of(7L, 9L))).isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void rejectsSourceReuseAndWrongOwnerBeforeAnRpcCanStart() {
        var base = refresh(1, List.of(7L));
        var other = new DdlOwner(new ExecutionAnchor("different", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        for (var table : List.of(candidate(base.owner(), base.sources().get(0).tableUuid()),
                candidate(other, new UUID(5, 9)))) {
            var substituted = new Intent(base.owner(), base.acceptanceSha256(), base.scope(), base.name(),
                    base.catalogIncarnation(), base.catalogRevision(), base.incarnation(), base.dynamicTable(),
                    base.sources(), base.epoch(), new Refresh("26".repeat(32), List.of(7L), table, metadata()));
            assertThatThrownBy(substituted::statementSha256).isInstanceOf(StatusRuntimeException.class);
        }
    }

    private static Intent refresh(long epoch, List<Long> heads) {
        var owner = new DdlOwner(new ExecutionAnchor("refresh", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        return new Intent(owner, "21".repeat(32), new Scope("tenant", "alice", 1, 0),
                new Name("lake", "sales", "totals"), "lake-1", 2, new UUID(1, 2), true,
                List.of(new Source(new Name("lake", "raw", "items"), "lake-1", new UUID(3, 4))),
                epoch, new Refresh("26".repeat(32), heads, candidate(owner, new UUID(5, 9)), metadata()));
    }

    private static TransferObject metadata() {
        var original = new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "12".repeat(32), "root/gen/metadata/v1.json", "exact-v1", 64);
        return new TransferObject(original, "34".repeat(32));
    }

    private static ManagedIcebergCatalogIntentCodec.CreateTable candidate(DdlOwner owner, UUID physical) {
        var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, "21".repeat(32), 1, java.util.Optional.empty());
        return new ManagedIcebergCatalogIntentCodec.CreateTable("__pangrova_materializations",
                MaterializationDefinitionClient.candidate(owner.anchor().executionId()), physical,
                "s3://bucket/root/gen", "s3://bucket/root/gen/metadata/v1.json", 2, Optional.of(permit));
    }
}
