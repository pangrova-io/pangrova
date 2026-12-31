package org.pangrova.metastore.client;

import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Source;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Interval;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationIntervalModeTest {
    private static final String ACCEPTANCE = "21".repeat(32);
    private static final String DEFINITION = "26".repeat(32);
    private static final String BEFORE_USE = "31".repeat(32);
    private static final String EXACT_SDK = "32".repeat(32);
    private static final String TARGET_HEAD = "51".repeat(32);
    private static final UUID BASE = new UUID(5, 9);

    @Test
    void exactIntervalTagsPreserveAllFourKindsAndRejectAnUnknownMapping() {
        assertThat(List.of(ChangeSetMode.values()).stream()
                .map(MaterializationDefinitionClient::intervalModeTag).toList())
                .containsExactly(1, 2, 3, 4);
        assertThat(List.of(ChangeSetMode.values()).stream()
                .allMatch(MaterializationDefinitionClient::isIntervalMode)).isTrue();
        assertThat(MaterializationDefinitionClient.isIntervalMode(null)).isFalse();
        assertThatThrownBy(() -> MaterializationDefinitionClient.intervalModeTag(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Interval(null, BASE, BEFORE_USE, 17, 23, EXACT_SDK, EXACT_SDK))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> request(null, BASE, 3))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void intervalRequestAndDefinitionEncodeTheActualKindWithoutDowngrading() {
        for (ChangeSetMode mode : List.of(ChangeSetMode.AFFECTED_KEY, ChangeSetMode.CDC)) {
            var request = request(mode, BASE, 3);
            var body = request.body();
            var identity = SourceCatalogIntentCodec.encode(out ->
                    MaterializationDefinitionClient.writeIdentity(out, request.owner(), request.acceptance(),
                            request.scope(), request.name(), request.catalogIncarnation(), request.catalogRevision(),
                            request.incarnation(), request.dynamic(), List.of(request.source()), request.epoch(),
                            OptionalLong.empty()));
            // publication revision, definition revision and definition digest precede the exact kind tag.
            assertThat(Byte.toUnsignedInt(body[identity.length + 8 + 8 + 32]))
                    .isEqualTo(MaterializationDefinitionClient.intervalModeTag(mode));
            var interval = interval(mode, request.digest());
            var intent = intent(request, interval);
            assertThat(request.matches(intent)).isTrue();
            assertThat(intent.statementSha256()).isNotBlank();
        }
        assertThat(request(ChangeSetMode.AFFECTED_KEY, BASE, 3).digest())
                .isNotEqualTo(request(ChangeSetMode.CDC, BASE, 3).digest());
        assertThat(request(ChangeSetMode.CDC, BASE, 3).digest())
                .isNotEqualTo(request(ChangeSetMode.CDC, new UUID(5, 10), 3).digest());
    }

    @Test
    void intervalMatchRejectsChangedKindOrBaseIdentity() {
        var request = request(ChangeSetMode.CDC, BASE, 3);
        var interval = interval(ChangeSetMode.CDC, request.digest());
        assertThat(request.matches(intent(request, interval))).isTrue();
        assertThat(request.matches(intent(request, interval(ChangeSetMode.AFFECTED_KEY, request.digest())))).isFalse();
        assertThat(request.matches(intent(request, new Interval(ChangeSetMode.CDC, new UUID(5, 10),
                BEFORE_USE, 17, 23, EXACT_SDK, request.digest())))).isFalse();
        assertThat(request.matches(intent(request, new Interval(ChangeSetMode.CDC, BASE,
                BEFORE_USE, 17, 23, EXACT_SDK, "33".repeat(32))))).isFalse();
    }

    private static MaterializationIntervalClient.Request request(ChangeSetMode mode, UUID base, long definitionRevision) {
        var owner = owner();
        return new MaterializationIntervalClient.Request(owner, ACCEPTANCE,
                new Scope("tenant", "alice", 1, 5), new Name("lake", "sales", "totals"), "lake-1", 2,
                new UUID(1, 2), true, new Source(new Name("lake", "raw", "items"), "lake-1", new UUID(3, 4)),
                2, definitionRevision, DEFINITION, mode, base, BEFORE_USE, 17, 23, 8, TARGET_HEAD);
    }

    private static Interval interval(ChangeSetMode mode, String preparation) {
        return new Interval(mode, BASE, BEFORE_USE, 17, 23, EXACT_SDK, preparation);
    }

    private static Intent intent(MaterializationIntervalClient.Request request, Interval interval) {
        var prepared = new ManagedIcebergCatalogIntentCodec.CreateTable("__pangrova_materializations",
                MaterializationDefinitionClient.candidate(request.owner().anchor().executionId()),
                new UUID(7, 9), "s3://bucket/root/gen", "s3://bucket/root/gen/metadata/v1.json", 2,
                Optional.of(new ManagedIcebergCatalogIntentCodec.DdlPermit(request.owner(), ACCEPTANCE, 1,
                        Optional.empty())));
        var metadata = new TransferObject(new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "12".repeat(32), "root/gen/metadata/v1.json",
                "exact-v1", 64), "34".repeat(32));
        return new Intent(request.owner(), ACCEPTANCE, request.scope(), request.name(), request.catalogIncarnation(),
                request.catalogRevision(), request.incarnation(), request.dynamic(), List.of(request.source()),
                request.epoch(), new Refresh(DEFINITION, List.of(request.targetHeadRevision()), prepared, metadata),
                OptionalLong.empty(), Optional.empty(), Optional.of(interval), Optional.empty(), Optional.empty());
    }

    private static DdlOwner owner() {
        return new DdlOwner(new ExecutionAnchor("refresh", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
    }
}
