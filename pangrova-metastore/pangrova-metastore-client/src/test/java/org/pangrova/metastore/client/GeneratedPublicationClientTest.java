package org.pangrova.metastore.client;

import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.GeneratedPublicationClient.Intent;
import org.pangrova.metastore.client.GeneratedPublicationClient.Manifest;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.time.Instant;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedPublicationClientTest {
    private static final ReadRoute ROUTE = ReadRoute.getDefaultInstance();
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);

    @Test
    void startMatchesRustAndChangesOnTakeover() {
        var intent = original();
        var request = intent.request(ROUTE, new SourceObjectTransfer.Start(), DEADLINE);
        assertThat(request.hasGeneratedPublication()).isTrue();
        assertThat(HexFormat.of().formatHex(request.getOperationId().toByteArray()))
                .isEqualTo("f77b537f1f7fbb71fc9952f04f229b0bb5e4f5b2830e78d75ee05553e0bf9fbe");
        var takeover = new Intent(intent.actor(), intent.holder(), 6, intent.revision(), intent.manifest());
        assertThat(takeover.request(ROUTE, new SourceObjectTransfer.Start(), DEADLINE).getOperationId())
                .isNotEqualTo(request.getOperationId());
        assertThat(intent.request(ROUTE, new SourceObjectTransfer.Reserve(), DEADLINE).getOperationId())
                .isNotEqualTo(request.getOperationId());
        var other = intent.holder().toBuilder().setIdentity(intent.holder().getIdentity().toBuilder()
                .setIncarnation("proc2")).build();
        assertThatThrownBy(() -> new Intent(intent.actor(), other, 5, 6, intent.manifest()))
                .isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void commitBindsOriginalVersionScopeAndBuild() {
        var intent = original();
        var manifest = intent.manifest();
        var target = manifest.target();
        var start = "07".repeat(32);
        var first = new SourceObjectTransfer.Commit(start, target.acknowledged("v1"));
        var second = new SourceObjectTransfer.Commit(start, target.acknowledged("v2"));
        assertThat(intent.request(ROUTE, first, DEADLINE).getOperationId())
                .isNotEqualTo(intent.request(ROUTE, second, DEADLINE).getOperationId());
        assertThatThrownBy(() -> new Manifest("q1", manifest.proposal(), "08".repeat(32), target, manifest.digest()))
                .isInstanceOf(StatusRuntimeException.class);
        var other = new ExactObjectRevision.Target(StorageType.S3, "09".repeat(32), target.objectKey(), 12);
        var changed = new SourceObjectTransfer.Ack(start, other.acknowledged("v1"));
        assertThatThrownBy(() -> intent.request(ROUTE, changed, DEADLINE))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Intent original() {
        var actor = new SourceCoordinatorActor(HexFormat.of().parseHex("01".repeat(32)), 2, "coord", "proc");
        var holder = CoordinatorProcessFence.newBuilder().setIdentity(CoordinatorProcessIdentity.newBuilder()
                .setCoordinatorId("coord").setIncarnation("proc")).setGeneration(3).setToken(4).build();
        var proposal = "03".repeat(32);
        var build = "04".repeat(32);
        var digest = "06".repeat(32);
        var target = new ExactObjectRevision.Target(StorageType.S3, "05".repeat(32),
                "private/" + GeneratedPublicationClient.key(proposal, build, digest), 12);
        return new Intent(actor, holder, 5, 6, new Manifest("q1", proposal, build, target, digest));
    }
}
