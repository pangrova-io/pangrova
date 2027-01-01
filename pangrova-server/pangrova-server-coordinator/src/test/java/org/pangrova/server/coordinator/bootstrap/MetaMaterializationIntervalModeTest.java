package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.enums.IncrementalStrategy;
import org.pangrova.parser.syntax.AntlrSqlParser;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaMaterializationIntervalModeTest {
    @Test
    void strategyMappingPreservesAppendPartitionKeyedAndCdcExactly() {
        assertThat(MetaMaterializationSession.intervalMode(null)).isEqualTo(ChangeSetMode.APPEND_ONLY);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.AUTO))
                .isEqualTo(ChangeSetMode.APPEND_ONLY);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.APPEND_ONLY))
                .isEqualTo(ChangeSetMode.APPEND_ONLY);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.PARTITION_REPLACE))
                .isEqualTo(ChangeSetMode.PARTITION_REPLACE);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.AFFECTED_KEY))
                .isEqualTo(ChangeSetMode.AFFECTED_KEY);
        assertThat(MetaMaterializationSession.intervalMode(IncrementalStrategy.CDC))
                .isEqualTo(ChangeSetMode.CDC);
    }

    @Test
    void groupedKindsRequirePlannedGroupingAndHaveExactKeyedFingerprint() {
        assertThatCode(() -> MetaMaterializationIntervalRead.requireQualifiedMode(ChangeSetMode.APPEND_ONLY, List.of()))
                .doesNotThrowAnyException();
        assertThatCode(() -> MetaMaterializationIntervalRead.requireQualifiedMode(ChangeSetMode.PARTITION_REPLACE, List.of()))
                .doesNotThrowAnyException();
        // Append and partition replacement never present a grouping selection.
        assertThatThrownBy(() -> MetaMaterializationIntervalRead.requireQualifiedMode(
                ChangeSetMode.APPEND_ONLY, List.of("city"))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaMaterializationIntervalRead.requireQualifiedMode(
                ChangeSetMode.PARTITION_REPLACE, List.of("city"))).isInstanceOf(SecurityException.class);
        for (var mode : List.of(ChangeSetMode.AFFECTED_KEY, ChangeSetMode.CDC)) {
            // A keyed definition without directly exposed grouping columns is refused.
            assertThatThrownBy(() -> MetaMaterializationIntervalRead.requireQualifiedMode(mode, List.of()))
                    .isInstanceOfSatisfying(PangrovaException.class, failure -> {
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE);
                        assertThat(failure.getMessage()).contains("grouping columns");
                        assertThat(failure.getMessage()).contains(mode.name());
                    });
            // A planned selection is admitted up to the exact endpoint proof.
            assertThatCode(() -> MetaMaterializationIntervalRead.requireQualifiedMode(mode, List.of("city")))
                    .doesNotThrowAnyException();
            var fingerprint = org.pangrova.protocol.catalog.MaterializationIntervalFingerprint.keyed(mode,
                    new java.util.UUID(3, 4), "s3://bucket/root", 17, 23, "1".repeat(64), "2".repeat(64),
                    "3".repeat(64), "4".repeat(64), "5".repeat(64));
            assertThat(fingerprint).matches("[0-9a-f]{64}");
            assertThat(fingerprint).isNotEqualTo("5".repeat(64));
        }
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.MaterializationIntervalFingerprint.keyed(
                ChangeSetMode.APPEND_ONLY, new java.util.UUID(3, 4), "s3://bucket/root", 17, 23,
                "1".repeat(64), "2".repeat(64), "3".repeat(64), "4".repeat(64), "5".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void keyedIntervalRolePlannerBindsBothOriginalEndpointsAndRejectsForeignMembership() {
        var sourceUuid = new java.util.UUID(3, 4);
        var baseGeneration = new java.util.UUID(5, 9);
        var grouped = org.pangrova.protocol.catalog.MaterializationGroupedMembership.create(
                ChangeSetMode.CDC, baseGeneration, 17, 23, "tenant", "lake", "raw", "items", sourceUuid,
                List.of(new org.pangrova.protocol.catalog.MaterializationGroupedMembership.Field(7, "region",
                        org.pangrova.protocol.catalog.MaterializationGroupedMembership.Scalar.STRING)),
                List.of(java.util.Collections.singletonList("eu")));
        var request = new org.pangrova.metastore.client.MaterializationIntervalClient.Request(
                new org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner(
                        new org.pangrova.execution.api.ownership.ExecutionAnchor("refresh", "coord", "inc", 3,
                                java.time.Instant.ofEpochSecond(1), java.time.Instant.ofEpochSecond(200)),
                        "19".repeat(32), 1),
                "21".repeat(32), new org.pangrova.metastore.client.MaterializationAuthorityClient.Scope(
                        "tenant", "alice", 1, 5),
                new org.pangrova.metastore.client.MaterializationAuthorityClient.Name("lake", "sales", "totals"),
                "lake-1", 2, new java.util.UUID(1, 2), true,
                new org.pangrova.metastore.client.MaterializationAuthorityClient.Source(
                        new org.pangrova.metastore.client.MaterializationAuthorityClient.Name("lake", "raw", "items"),
                        "lake-1", sourceUuid),
                2, 3, "26".repeat(32), ChangeSetMode.CDC, baseGeneration, "31".repeat(32), 17, 23, 8,
                "51".repeat(32), grouped);
        var target = wire(1, 23, sourceUuid, "s3://bucket/root", "60".repeat(32), "61".repeat(32));
        var before = wire(2, 17, sourceUuid, "s3://bucket/root", "62".repeat(32), "63".repeat(32));
        var base = wire(3, 11, new java.util.UUID(7, 8), "s3://bucket/base", "64".repeat(32), "65".repeat(32));
        var observation = new org.pangrova.metastore.client.MaterializationIntervalClient.Observation(
                request, 9, java.time.Instant.ofEpochSecond(200), "72".repeat(32),
                List.of(endpoint(target), endpoint(before), endpoint(base)));
        var interval = MetaMaterializationIntervalRead.keyedInterval(observation, grouped);
        var expected = org.pangrova.protocol.catalog.MaterializationIntervalFingerprint.keyed(
                ChangeSetMode.CDC, sourceUuid, "s3://bucket/root", 17, 23,
                "62".repeat(32), "63".repeat(32), "60".repeat(32), "61".repeat(32), grouped.sha256Hex());
        assertThat(interval.fingerprint()).isEqualTo(expected);
        assertThat(interval.fingerprint()).isNotEqualTo(grouped.sha256Hex());
        var foreign = org.pangrova.protocol.catalog.MaterializationGroupedMembership.create(
                ChangeSetMode.CDC, baseGeneration, 17, 23, "tenant", "lake", "raw", "items", sourceUuid,
                List.of(new org.pangrova.protocol.catalog.MaterializationGroupedMembership.Field(7, "region",
                        org.pangrova.protocol.catalog.MaterializationGroupedMembership.Scalar.STRING)),
                List.of(java.util.Collections.singletonList("us")));
        assertThatThrownBy(() -> MetaMaterializationIntervalRead.keyedInterval(observation, foreign))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaMaterializationIntervalRead.keyedInterval(observation, null))
                .isInstanceOf(SecurityException.class);
        var changedRoot = new org.pangrova.metastore.client.MaterializationIntervalClient.Observation(
                request, 9, java.time.Instant.ofEpochSecond(200), "72".repeat(32),
                List.of(endpoint(wire(1, 23, sourceUuid, "s3://bucket/other", "60".repeat(32), "61".repeat(32))),
                        endpoint(before), endpoint(base)));
        assertThatThrownBy(() -> MetaMaterializationIntervalRead.keyedInterval(changedRoot, grouped))
                .isInstanceOf(SecurityException.class);
    }

    private static org.pangrova.protocol.meta.v1.MaterializationIntervalSource wire(int role, long snapshot,
            java.util.UUID uuid, String root, String headSha, String membershipSha) {
        var bytes = java.nio.ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits())
                .putLong(uuid.getLeastSignificantBits()).array();
        return org.pangrova.protocol.meta.v1.MaterializationIntervalSource.newBuilder()
                .setRole(role).setCatalog("lake").setSchema("raw").setName("items")
                .setTableUuid(com.google.protobuf.ByteString.copyFrom(bytes)).setHeadRevision(9)
                .setSnapshotId(snapshot).setNativeHeadSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(headSha)))
                .setNativeMembershipSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(membershipSha)))
                .setRoot(root).build();
    }

    private static org.pangrova.metastore.client.MaterializationIntervalClient.Endpoint endpoint(
            org.pangrova.protocol.meta.v1.MaterializationIntervalSource wire) {
        var uuid = java.nio.ByteBuffer.wrap(wire.getTableUuid().toByteArray());
        return new org.pangrova.metastore.client.MaterializationIntervalClient.Endpoint(wire, null,
                new java.util.UUID(uuid.getLong(), uuid.getLong()), wire.getHeadRevision(), wire.getSnapshotId(),
                "", null, wire.getRoot(), "", null, "");
    }

    @Test
    void groupingSelectionComesOnlyFromDirectlyExposedGroupByColumns() {
        var parser = new AntlrSqlParser();
        assertThat(MetaMaterializationIntervalRead.groupingColumns((Query) parser.parse(
                "SELECT city, count(*) AS n FROM raw.events GROUP BY city"))).containsExactly("city");
        assertThat(MetaMaterializationIntervalRead.groupingColumns((Query) parser.parse(
                "SELECT city, region FROM raw.events GROUP BY city, region"))).containsExactly("city", "region");
        assertThat(MetaMaterializationIntervalRead.groupingColumns(
                (Query) parser.parse("SELECT id FROM raw.events"))).isEmpty();
        assertThat(MetaMaterializationIntervalRead.groupingColumns((Query) parser.parse(
                "SELECT city FROM raw.events GROUP BY city HAVING count(*) > 1"))).isEmpty();
        assertThat(MetaMaterializationIntervalRead.groupingColumns((Query) parser.parse(
                "SELECT city FROM raw.events GROUP BY rollup(city)"))).isEmpty();
    }
}
