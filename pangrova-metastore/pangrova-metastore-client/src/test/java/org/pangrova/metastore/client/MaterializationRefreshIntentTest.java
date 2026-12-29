package org.pangrova.metastore.client;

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
        assertThat(HexFormat.of().formatHex(request.getOperationId().toByteArray())).isEqualTo(intent.statementSha256());
        assertThat(request.hasMaterializationRefresh()).isTrue();
        assertThat(intent.statementSha256()).isEqualTo(
                "e604ca768e3d51ba2df19aac583a96b5ac71984d1f3993f8e4c5cc16e6ec3756");
        assertThat(refresh(2, List.of(7L)).statementSha256()).isNotEqualTo(intent.statementSha256());
        assertThat(refresh(1, List.of(8L)).statementSha256()).isNotEqualTo(intent.statementSha256());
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

    private static org.pangrova.metastore.api.ImmutableRootRef.ObjectRef metadata() {
        var original = new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "12".repeat(32), "root/gen/metadata/v1.json", "exact-v1", 64);
        return new org.pangrova.metastore.api.ImmutableRootRef.ObjectRef(original, "34".repeat(32));
    }

    private static ManagedIcebergCatalogIntentCodec.CreateTable candidate(DdlOwner owner, UUID physical) {
        var permit = new ManagedIcebergCatalogIntentCodec.CreatePermit(owner, "21".repeat(32), 1, java.util.Optional.empty());
        return new ManagedIcebergCatalogIntentCodec.CreateTable("__pangrova_materializations",
                MaterializationDefinitionClient.candidate(owner.anchor().executionId()), physical,
                "s3://bucket/root/gen", "s3://bucket/root/gen/metadata/v1.json", 2, Optional.of(permit));
    }
}
