package org.pangrova.client.http;

import org.pangrova.client.http.catalog.enums.CatalogFileStorage;
import org.pangrova.client.http.catalog.enums.CatalogVolumeType;
import org.pangrova.client.http.catalog.enums.CatalogStageType;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogMetadataClientFlightTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final String TOKEN = "catalog-fixture";
    private static final MetadataTableIdentifier TABLE = new MetadataTableIdentifier(List.of("lake", "raw"), "items");

    @Test
    void explicitEmptyBlobWindowsRecheckTheOriginalManifest() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var media = client.mediaRef("lake", "raw", "items", "payload", 5, 4, Map.of(), TIMEOUT).orElseThrow();
            assertThat(media.readAt(media.size(), 0)).isEmpty();
            fixture.blobManifest = "cd".repeat(32);
            assertThatThrownBy(() -> media.readAt(1, 0))
                    .isInstanceOf(org.pangrova.common.client.exception.PangrovaProtocolException.class)
                    .hasMessageContaining("Blob manifest or size changed");
            assertThat(fixture.sql).containsExactly(
                    "CALL \"lake\".read_blob('raw.items', 'payload', 5, 4, 0, 0)",
                    "CALL \"lake\".read_blob('raw.items', 'payload', 5, 4, 3, 0)",
                    "CALL \"lake\".read_blob('raw.items', 'payload', 5, 4, 1, 0)");
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void actualArrowCoreMetadataAndSingleSlotCatalogTraversal() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            assertThat(read(metadata.listCatalogs(TIMEOUT))).containsExactly("lake", "湖");
            assertThat(read(metadata.listSchemas("lake", "raw%", TIMEOUT))).containsExactly("raw", "raw_archive");
            try (var tables = metadata.listTables(List.of("lake"), "raw%", "a\\_%", TIMEOUT)) {
                assertThat(tables.next()).isTrue();
                assertThat(tables.row()).isEqualTo(new MetadataTableIdentifier(List.of("lake", "raw"), "a_one"));
                assertThat(tables.next()).isTrue();
                assertThat(tables.row()).isEqualTo(new MetadataTableIdentifier(List.of("lake", "raw_archive"), "a_two"));
                assertThat(tables.next()).isFalse();
                assertThat(tables.complete()).isTrue();
            }
            assertThat(read(metadata.describeTable(TABLE, TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.ColumnDescription("id", "BIGINT"),
                    new CatalogMetadataClient.ColumnDescription("media", "STRUCT"));
            assertThat(read(metadata.listColumns(TABLE, "m%", TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.ColumnDescription("media", "STRUCT"));
            assertThat(read(metadata.describeTableExtended(TABLE, TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.ExtendedColumnDescription("id", "BIGINT", null, "42"),
                    new CatalogMetadataClient.ExtendedColumnDescription("media", "STRUCT",
                            CatalogFileStorage.MANAGED, null),
                    new CatalogMetadataClient.ExtendedColumnDescription("label", "VARCHAR", null, ""));
            assertThat(read(metadata.describeCatalog("lake", TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.CatalogDescription("lake", "ICEBERG", "iceberg", "ACTIVE", 3));
            assertThat(fixture.sql).containsExactly("SHOW CATALOGS", "SHOW SCHEMAS IN \"lake\"",
                    "SHOW SCHEMAS IN \"lake\"", "SHOW TABLES IN \"lake\".\"raw\"",
                    "SHOW TABLES IN \"lake\".\"raw_archive\"", "DESCRIBE TABLE \"lake\".\"raw\".\"items\"",
                    "DESCRIBE TABLE \"lake\".\"raw\".\"items\"",
                    "DESCRIBE TABLE \"lake\".\"raw\".\"items\" EXTENDED", "DESCRIBE CATALOG \"lake\"");
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
            assertThat(fixture.peakActive).hasValue(1);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void actualTypedViewStageAndVolumeMetadataPreservesDeclaredFileSpaceIdentity() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            var namespace = List.of("lake", "raw");
            assertThat(read(metadata.listViews(namespace, TIMEOUT))).containsExactly("summary");
            var stage = new CatalogMetadataClient.StageInfo("media", CatalogStageType.EXTERNAL,
                    "s3://acme/media", "profile", true, "", "alice");
            var internal = new CatalogMetadataClient.StageInfo("scratch", CatalogStageType.INTERNAL,
                    "", "", false, "", "alice");
            assertThat(read(metadata.listStages(namespace, TIMEOUT))).containsExactly(stage, internal);
            var volume = new CatalogMetadataClient.VolumeInfo("landing", CatalogVolumeType.EXTERNAL,
                    "profile", "oss://acme/media", "", "alice");
            assertThat(read(metadata.listVolumes(namespace, TIMEOUT))).containsExactly(volume);
            var created = Instant.parse("2026-11-30T00:00:00Z");
            var updated = Instant.parse("2026-12-01T00:00:00Z");
            assertThat(read(metadata.describeStage(namespace, "media", TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.FileSpaceDescription<>(stage, created, updated));
            assertThat(read(metadata.describeVolume(namespace, "landing", TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.FileSpaceDescription<>(volume, created, updated));
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void actualEmptyFileSpaceArrowSchemaIsTheSameTypedContract() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.emptyFileSpaces = true;
            var namespace = List.of("lake", "raw");
            assertThat(read(client.catalogMetadata().listStages(namespace, TIMEOUT))).isEmpty();
            assertThat(read(client.catalogMetadata().listVolumes(namespace, TIMEOUT))).isEmpty();
            assertThat(fixture.cancellations).hasValue(0);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void connectorMetadataKeepsDifferentNativeSchemasAndDetachedNullableRows() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            CatalogMetadataRow previous;
            try (var snapshots = metadata.listSnapshots(TABLE, TIMEOUT)) {
                assertThat(snapshots.columns()).extracting(column -> column.name())
                        .containsExactly("snapshot_id", "parent_id", "operation");
                assertThat(snapshots.columns()).extracting(column -> column.sqlType())
                        .containsExactly(Types.BIGINT, Types.BIGINT, Types.VARCHAR);
                assertThat(snapshots.next()).isTrue();
                previous = snapshots.row();
                assertThat(previous.value("snapshot_id")).isEqualTo(7L);
                assertThat(previous.value("parent_id")).isNull();
                assertThatThrownBy(() -> previous.value("not_in_schema")).isInstanceOf(IllegalArgumentException.class);
                assertThat(snapshots.next()).isTrue();
                assertThat(snapshots.row().values()).containsExactly(8L, 7L, "append");
                assertThat(snapshots.next()).isFalse();
                assertThat(snapshots.awaitDrained().drained()).isTrue();
            }
            assertThat(previous.values()).containsExactly(7L, null, "append");
            var other = new MetadataTableIdentifier(List.of("lake", "raw"), "other_format");
            var different = read(metadata.listSnapshots(other, TIMEOUT)).get(0);
            assertThat(different.columns()).extracting(column -> column.name())
                    .containsExactly("snapshot_id", "schema_id", "commit_user");
            assertThat(different.values()).containsExactly(4L, 2L, "writer");

            var data = read(metadata.listDataFiles(TABLE, TIMEOUT)).get(0);
            assertThat(data.value("file_size_in_bytes")).isEqualTo(4096L);
            assertThat((byte[]) data.value("lower_bound")).containsExactly((byte) 3, (byte) 5);
            var manifest = read(metadata.listManifests(TABLE, TIMEOUT)).get(0);
            assertThat(manifest.value("partition_spec_id")).isEqualTo(2);
            assertThat(manifest.value("length")).isEqualTo(1024L);
            try (var partitions = metadata.listPartitions(TABLE, TIMEOUT)) {
                assertThat(partitions.columns()).extracting(column -> column.name())
                        .containsExactly("partition", "record_count");
                assertThat(partitions.columns().get(1).sqlType()).isEqualTo(Types.BIGINT);
                assertThat(partitions.next()).isFalse();
                assertThat(partitions.awaitDrained().drained()).isTrue();
            }
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void tableControlsPreserveStableNumericSchemaAndNativeSentinels() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            var namespace = List.of("lake", "raw");
            try (var controls = metadata.listTableControls(namespace, TIMEOUT)) {
                assertThat(controls.columns()).hasSize(16);
                assertThat(controls.columns().stream().filter(column -> column.sqlType() == Types.BIGINT)
                        .map(column -> column.name()).toList()).containsExactly(
                                "metadata_revision", "stats_version", "stats_row_count", "stats_data_size");
                assertThat(controls.next()).isTrue();
                assertThat(controls.row().value("ownership_mode")).isEqualTo("OBSERVED");
                assertThat(controls.row().value("table_id")).isNull();
                assertThat(controls.row().value("stats_version")).isEqualTo(-1L);
                assertThat(controls.row().value("stats_row_count")).isEqualTo(-1L);
                assertThat(controls.next()).isTrue();
                assertThat(controls.row().value("stats_row_count")).isEqualTo(7L);
                assertThat(controls.row().value("stats_data_size")).isEqualTo(700L);
                assertThat(controls.next()).isFalse();
                assertThat(controls.awaitDrained().drained()).isTrue();
            }
            fixture.emptyTableControls = true;
            try (var empty = metadata.listTableControls(namespace, TIMEOUT)) {
                assertThat(empty.columns().get(9).sqlType()).isEqualTo(Types.BIGINT);
                assertThat(empty.columns().get(12).sqlType()).isEqualTo(Types.BIGINT);
                assertThat(empty.next()).isFalse();
                assertThat(empty.awaitDrained().drained()).isTrue();
            }
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void nativeFormatUnsupportedRelationKeepsActualQueryFailure() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.failNativeRelation = true;
            assertThatThrownBy(() -> client.catalogMetadata().listManifests(TABLE, TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("METADATA_RELATION_UNAVAILABLE"));
            assertThat(fixture.sql).containsExactly("SHOW MANIFESTS FROM \"lake\".\"raw\".\"items\"");
            assertThat(fixture.cancellations).hasValue(0);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void actualPublicStreamMetadataAndEmptyDescriptionKeepTheirDeclaredSchema() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            var streaming = read(metadata.listStreams(TIMEOUT)).get(0);
            assertThat(streaming.columns()).extracting(column -> column.name()).containsExactly(
                    "stream_name", "tenant_id", "state", "target_table", "source_format", "created_at");
            assertThat(streaming.values()).containsExactly("orders-stream", "tenant-a", "SUSPENDED",
                    "lake.raw.orders", "debezium-json", "2026-12-01T00:00:00Z");
            var description = read(metadata.describeStream("orders-stream", TIMEOUT)).get(0);
            assertThat(description.columns()).extracting(column -> column.name()).containsExactly(
                    "stream_name", "tenant_id", "state", "target_table", "source_format", "created_at",
                    "source_provider", "updated_at", "target_kind", "event_worker_capacity");
            assertThat(description.value("source_provider")).isEqualTo("kafka");
            assertThat(description.value("updated_at")).isEqualTo("2026-12-01T00:01:00Z");
            assertThat(description.value("target_kind")).isEqualTo("EVENT_TABLE");
            assertThat(description.value("event_worker_capacity")).isEqualTo("INACTIVE");
            fixture.emptyStreams = true;
            try (var empty = metadata.describeStream("orders-stream", TIMEOUT)) {
                assertThat(empty.columns()).hasSize(10);
                assertThat(empty.next()).isFalse();
                assertThat(empty.awaitDrained().drained()).isTrue();
            }
            assertThat(read(metadata.listStreams(TIMEOUT))).isEmpty();
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void actualIndexDescriptorsAndReferenceRelationsRetainNativeTypesAndSchema() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            var index = read(metadata.listIndexes(TABLE, TIMEOUT)).get(0);
            assertThat(index.value("index_name")).isEqualTo("orders_idx");
            assertThat(index.value("generation")).isEqualTo(3);
            assertThat(index.value("stale_reason")).isNull();
            fixture.emptyIndexes = true;
            try (var empty = metadata.listIndexes(TABLE, TIMEOUT)) {
                assertThat(empty.columns().get(9).sqlType()).isEqualTo(Types.INTEGER);
                assertThat(empty.next()).isFalse();
                assertThat(empty.awaitDrained().drained()).isTrue();
            }
            var branch = read(metadata.listBranches(TABLE, TIMEOUT)).get(0);
            assertThat(branch.columns()).extracting(column -> column.name())
                    .containsExactly("name", "snapshot_id", "min_snapshots_to_keep");
            assertThat(branch.values()).containsExactly("main", 7L, 2);
            var tag = read(metadata.listTags(TABLE, TIMEOUT)).get(0);
            assertThat(tag.columns()).extracting(column -> column.name()).containsExactly("name", "snapshot_id");
            assertThat(tag.values()).containsExactly("stable", 7L);
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void actualIndexStatusExposesTypedPublicationCoverageAndRestrictedNulls() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            try (var statuses = metadata.listIndexesWithStatus(TABLE, TIMEOUT)) {
                assertThat(statuses.columns()).extracting(column -> column.name()).containsExactly(
                        "index_name", "index_type", "columns", "state", "stale_reason", "created_at", "algorithm",
                        "metric", "index_id", "generation", "build_snapshot_id", "last_indexed_snapshot_id",
                        "updated_at", "current_snapshot_id", "publication_generation", "publication_snapshot_id",
                        "published_at", "freshness_status", "coverage_status", "published_source_objects",
                        "current_files", "covered_files", "coverage_ratio");
                assertThat(statuses.columns().get(14).sqlType()).isEqualTo(Types.INTEGER);
                assertThat(statuses.columns().get(19).sqlType()).isEqualTo(Types.BIGINT);
                assertThat(statuses.columns().get(20).sqlType()).isEqualTo(Types.BIGINT);
                assertThat(statuses.columns().get(21).sqlType()).isEqualTo(Types.BIGINT);
                assertThat(statuses.columns().get(22).sqlType()).isEqualTo(Types.DOUBLE);
                assertThat(statuses.next()).isTrue();
                assertThat(statuses.row().value("generation")).isEqualTo(3);
                assertThat(statuses.row().value("publication_generation")).isEqualTo(3);
                assertThat(statuses.row().value("current_snapshot_id")).isEqualTo("snapshot-current");
                assertThat(statuses.row().value("publication_snapshot_id")).isEqualTo("snapshot-current");
                assertThat(statuses.row().value("published_at")).isEqualTo("2026-12-01T00:01:00Z");
                assertThat(statuses.row().value("freshness_status")).isEqualTo("CURRENT_SOURCE");
                assertThat(statuses.row().value("coverage_status")).isEqualTo("PARTIAL");
                assertThat(statuses.row().value("published_source_objects")).isEqualTo(1L);
                assertThat(statuses.row().value("current_files")).isEqualTo(2L);
                assertThat(statuses.row().value("covered_files")).isEqualTo(1L);
                assertThat(statuses.row().value("coverage_ratio")).isEqualTo(0.5);
                assertThat(statuses.next()).isTrue();
                assertThat(statuses.row().value("freshness_status")).isEqualTo("RESTRICTED");
                assertThat(statuses.row().value("coverage_status")).isEqualTo("UNKNOWN");
                assertThat(statuses.row().value("current_snapshot_id")).isNull();
                assertThat(statuses.row().value("publication_generation")).isNull();
                assertThat(statuses.row().value("publication_snapshot_id")).isNull();
                assertThat(statuses.row().value("published_at")).isNull();
                assertThat(statuses.row().value("published_source_objects")).isNull();
                assertThat(statuses.row().value("current_files")).isNull();
                assertThat(statuses.row().value("covered_files")).isNull();
                assertThat(statuses.row().value("coverage_ratio")).isNull();
                assertThat(statuses.next()).isFalse();
                assertThat(statuses.awaitDrained().drained()).isTrue();
            }
            fixture.emptyIndexes = true;
            try (var empty = metadata.listIndexesWithStatus(TABLE, TIMEOUT)) {
                assertThat(empty.columns()).hasSize(23);
                assertThat(empty.columns().get(22).sqlType()).isEqualTo(Types.DOUBLE);
                assertThat(empty.next()).isFalse();
                assertThat(empty.awaitDrained().drained()).isTrue();
            }
            assertThat(fixture.sql).containsExactly("SHOW INDEXES FROM \"lake\".\"raw\".\"items\" WITH STATUS",
                    "SHOW INDEXES FROM \"lake\".\"raw\".\"items\" WITH STATUS");
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void indexStatusRejectsTheDescriptorOnlySchemaWithoutFallback() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.wrongIndexStatusSchema = true;
            assertThatThrownBy(() -> client.catalogMetadata().listIndexesWithStatus(TABLE, TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.sql).containsExactly("SHOW INDEXES FROM \"lake\".\"raw\".\"items\" WITH STATUS");
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void indexStatusRejectsTextCoverageRatioInsteadOfCoercingIt() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.wrongIndexStatusRatio = true;
            assertThatThrownBy(() -> client.catalogMetadata().listIndexesWithStatus(TABLE, TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.sql).containsExactly("SHOW INDEXES FROM \"lake\".\"raw\".\"items\" WITH STATUS");
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void explicitManifestLimitCancelsOwnedSchemaQueryWithoutStartingAnyTableQuery() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var options = new CatalogMetadataClient.TableScanOptions(null, null, 1, 4096, TIMEOUT);
            assertThatThrownBy(() -> client.catalogMetadata().listTables(List.of("lake"), options))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("CATALOG_SCHEMA_MANIFEST_LIMIT"));
            assertThat(fixture.sql).containsExactly("SHOW SCHEMAS IN \"lake\"");
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void exactSchemaExclusionIsLocalAndByteManifestLimitDoesNotAdmitTables() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            try (var excluded = client.catalogMetadata().listTables(List.of("lake", "raw"), "other%", null,
                    TIMEOUT)) {
                assertThat(excluded.next()).isFalse();
                assertThat(excluded.complete()).isTrue();
            }
            assertThat(fixture.sql).isEmpty();
            var options = new CatalogMetadataClient.TableScanOptions(null, null, 4, 3, TIMEOUT);
            assertThatThrownBy(() -> client.catalogMetadata().listTables(List.of("lake"), options))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("CATALOG_SCHEMA_MANIFEST_LIMIT"));
            assertThat(fixture.sql).containsExactly("SHOW SCHEMAS IN \"lake\"");
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void actualFlightEofDoesNotConcealFailedQueryTerminal() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.failAfterStream = true;
            try (var cursor = client.catalogMetadata().listCatalogs(TIMEOUT)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.next()).isTrue();
                assertThatThrownBy(cursor::next).isInstanceOfSatisfying(PangrovaClientException.class,
                        failure -> assertThat(failure.errorCode()).isEqualTo("METADATA_FIXTURE_FAILED"));
                assertThat(cursor.completion()).isEmpty();
            }
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void earlyCloseOfActualFlightCancelsOwnedQueryOnceWithoutInventingDrain() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.leaveOpen = true;
            var cursor = client.catalogMetadata().listCatalogs(TIMEOUT);
            assertThat(cursor.next()).isTrue();
            cursor.close();
            cursor.close();
            assertThat(cursor.completion()).isEmpty();
            assertThat(fixture.streamCancelled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void explicitCancelThenCloseDoesNotReplayTheOwnedCancellation() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.leaveOpen = true;
            var cursor = client.catalogMetadata().listCatalogs(TIMEOUT);
            assertThat(cursor.next()).isTrue();
            assertThat(cursor.cancel()).isEqualTo(org.pangrova.common.client.enums.CancelOutcome.CANCEL_ACCEPTED);
            cursor.close();
            assertThat(cursor.completion()).isEmpty();
            assertThat(fixture.cancellations).hasValue(1);
            assertThat(fixture.streamCancelled.await(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void actualWrongArrowSchemaIsRejectedWithoutPublishingRows() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.wrongSchema = true;
            assertThatThrownBy(() -> client.catalogMetadata().listCatalogs(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    private static <T> List<T> read(CatalogMetadataCursor<T> cursor) {
        try (cursor) {
            List<T> rows = new ArrayList<>();
            while (cursor.next()) rows.add(cursor.row());
            assertThat(cursor.completion()).isPresent();
            assertThat(cursor.completion().orElseThrow().state()).isEqualTo("FINISHED");
            assertThat(cursor.awaitDrained().drained()).isTrue();
            return rows;
        }
    }

    record Data(List<String> columns, List<List<Object>> rows, Map<String, Integer> declaredTypes) {
        Data(List<String> columns, List<List<Object>> rows) {
            this(columns, rows, Map.of());
        }
    }

    private static final class Query {
        final String id = UUID.randomUUID().toString();
        final Data data;
        volatile boolean sent;
        volatile boolean cancelled;
        volatile boolean drained;

        Query(Data data) {
            this.data = data;
        }
    }

    static final class Fixture implements AutoCloseable {
        private final RootAllocator allocator = new RootAllocator(32L * 1024 * 1024);
        private final ExecutorService writer = Executors.newSingleThreadExecutor();
        private final Map<String, Query> queries = new ConcurrentHashMap<>();
        private final AtomicReference<Query> active = new AtomicReference<>();
        private final CountDownLatch streamCancelled = new CountDownLatch(1);
        final List<String> sql = new CopyOnWriteArrayList<>();
        final AtomicInteger overlappingSubmissions = new AtomicInteger();
        private final AtomicInteger peakActive = new AtomicInteger();
        final AtomicInteger cancellations = new AtomicInteger();
        private final FlightServer flight;
        private final HttpServer http;
        private volatile String blobManifest = "ab".repeat(32);
        private volatile boolean leaveOpen;
        private volatile boolean failAfterStream;
        private volatile boolean wrongSchema;
        volatile Data extendedDescribeOverride;
        volatile Data storageProfilesOverride;
        volatile Data semanticViewsOverride;
        volatile Data embeddingModelsOverride;
        volatile boolean wrongStorageProfileRegionType;
        private volatile boolean emptyFileSpaces;
        private volatile boolean emptyTableControls;
        volatile boolean failNativeRelation;
        private volatile boolean emptyStreams;
        volatile boolean emptyMaterializations;
        volatile boolean wrongMaterializationName;
        volatile boolean wrongMaterializationRevision;
        private volatile boolean emptyIndexes;
        private volatile boolean wrongIndexStatusSchema;
        private volatile boolean wrongIndexStatusRatio;

        Fixture() throws Exception {
            flight = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                    new Producer()).build().start();
            http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            http.createContext("/v1/query/submit", this::submit);
            http.createContext("/v1/query/", this::request);
            http.start();
        }

        PangrovaRestClient client() {
            return PangrovaRestClient.builder().coordinatorHost("127.0.0.1").coordinatorPort(http.getAddress().getPort())
                    .authentication(ClientAuthentication.bearer(TOKEN)).build();
        }

        private void submit(HttpExchange exchange) throws IOException {
            requireAuthentication(exchange);
            String command = JsonMapperFactory.reader().readTree(exchange.getRequestBody()).get("query").textValue();
            var query = new Query(data(command));
            if (!active.compareAndSet(null, query)) {
                overlappingSubmissions.incrementAndGet();
                reply(exchange, 503, Map.of("error_code", "FIXTURE_CAPACITY", "message", "single query slot owned"));
                return;
            }
            peakActive.accumulateAndGet(1, Math::max);
            sql.add(command);
            queries.put(query.id, query);
            reply(exchange, 200, new SubmitQueryResponse(query.id, "QUEUED", ResultDisposition.PENDING,
                    null, List.of(), new QueryOwnerEndpoint("fixture-owner", "fixture-generation", "127.0.0.1",
                    http.getAddress().getPort())));
        }

        private void request(HttpExchange exchange) throws IOException {
            requireAuthentication(exchange);
            String[] path = exchange.getRequestURI().getPath().split("/");
            Query query = queries.get(path[3]);
            assertThat(query).isNotNull();
            if ("cancel".equals(path[4])) {
                cancellations.incrementAndGet();
                query.cancelled = true;
                reply(exchange, 202, Map.of("query_id", query.id, "cancelled", true, "outcome", "CANCEL_ACCEPTED"));
            } else {
                String parameters = exchange.getRequestURI().getRawQuery();
                if (query.sent && parameters.contains("until=DRAINED")) {
                    query.drained = true;
                    active.compareAndSet(query, null);
                }
                if (failNativeRelation) {
                    active.compareAndSet(query, null);
                    reply(exchange, 200, Map.of("query_id", query.id, "state", "FAILED", "result_disposition", "NONE",
                            "version", 2, "drained", true, "error", Map.of("error_code", "METADATA_RELATION_UNAVAILABLE",
                                    "message", "Native metadata relation is not supported by this fixture")));
                    return;
                }
                if (query.sent && failAfterStream) {
                    reply(exchange, 200, Map.of("query_id", query.id, "state", "FAILED", "result_disposition", "NONE",
                            "version", 2, "drained", false, "error", Map.of("error_code", "METADATA_FIXTURE_FAILED",
                                    "message", "Actual final fixture query failure")));
                    return;
                }
                reply(exchange, 200, Map.of("query_id", query.id, "state", query.sent ? "FINISHED" : "RUNNING",
                        "result_disposition", "STREAM", "result_endpoint",
                        new ResultEndpoint("127.0.0.1", flight.getPort(), query.id, "grpc"),
                        "version", query.drained ? 3 : query.sent ? 2 : 1, "drained", query.drained));
            }
        }

        private static void requireAuthentication(HttpExchange exchange) {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer " + TOKEN);
        }

        private Data data(String command) {
            return switch (command) {
                case "CALL \"lake\".read_blob('raw.items', 'payload', 5, 4, 0, 0)",
                        "CALL \"lake\".read_blob('raw.items', 'payload', 5, 4, 3, 0)",
                        "CALL \"lake\".read_blob('raw.items', 'payload', 5, 4, 1, 0)" ->
                        new Data(List.of("is_null", "size_bytes", "data_base64", "manifest_sha256"),
                                List.of(List.of(false, 3L, "", blobManifest)),
                                Map.of("is_null", Types.BOOLEAN, "size_bytes", Types.BIGINT,
                                        "data_base64", Types.VARCHAR, "manifest_sha256", Types.VARCHAR));
                case "SHOW CATALOGS" -> names(wrongSchema ? "incorrect_name" : "catalog_name", "lake", "湖");
                case "SHOW SCHEMAS IN \"lake\"" -> names("schema_name", "raw", "other", "raw_archive");
                case "SHOW TABLES IN \"lake\".\"raw\"" -> names("table_name", "a_one", "beta");
                case "SHOW TABLES IN \"lake\".\"raw_archive\"" -> names("table_name", "a_two");
                case "DESCRIBE TABLE \"lake\".\"raw\".\"items\"" -> new Data(List.of("column_name", "data_type"),
                        List.of(List.of("id", "BIGINT"), List.of("media", "STRUCT")));
                case "DESCRIBE TABLE \"lake\".\"raw\".\"items\" EXTENDED" ->
                    extendedDescribeOverride != null ? extendedDescribeOverride
                            : new Data(List.of("column_name", "data_type", "file_storage", "write_default"),
                            List.of(java.util.Arrays.asList("id", "BIGINT", null, "42"),
                                    java.util.Arrays.asList("media", "STRUCT", "MANAGED", null),
                                    java.util.Arrays.asList("label", "VARCHAR", null, "")));
                case "SHOW VIEWS FROM \"lake\".\"raw\"" -> names("view_name", "summary");
                case "SHOW STAGES IN \"lake\".\"raw\"" -> stages(false);
                case "SHOW VOLUMES FROM \"lake\".\"raw\"" -> volumes(false);
                case "DESCRIBE STAGE \"lake\".\"raw\".\"media\"" -> stages(true);
                case "DESCRIBE VOLUME \"lake\".\"raw\".\"landing\"" -> volumes(true);
                case "SHOW SNAPSHOTS FROM \"lake\".\"raw\".\"items\"" ->
                    new Data(List.of("snapshot_id", "parent_id", "operation"),
                            List.of(java.util.Arrays.asList(7L, null, "append"), List.of(8L, 7L, "append")));
                case "SHOW SNAPSHOTS FROM \"lake\".\"raw\".\"other_format\"" ->
                    new Data(List.of("snapshot_id", "schema_id", "commit_user"),
                            List.of(List.of(4L, 2L, "writer")));
                case "SHOW FILES FROM \"lake\".\"raw\".\"items\"" ->
                    new Data(List.of("file_path", "file_size_in_bytes", "lower_bound"),
                            List.of(List.of("file.parquet", 4096L, new byte[]{3, 5})));
                case "SHOW MANIFESTS FROM \"lake\".\"raw\".\"items\"" ->
                    new Data(List.of("path", "length", "partition_spec_id"),
                            List.of(List.of("manifest.avro", 1024L, 2)));
                case "SHOW PARTITIONS FROM \"lake\".\"raw\".\"items\"" ->
                    new Data(List.of("partition", "record_count"), List.of());
                case "SHOW TABLE CONTROLS FROM \"lake\".\"raw\"" -> tableControls();
                case "SHOW STORAGE PROFILES" -> java.util.Objects.requireNonNull(storageProfilesOverride);
                case "SHOW SEMANTIC VIEWS", "SHOW SEMANTIC VIEWS FROM \"sales\"",
                        "SHOW SEMANTIC VIEWS FROM \"lake\".\"sales\"" ->
                    java.util.Objects.requireNonNull(semanticViewsOverride);
                case "SHOW EMBEDDING MODELS" -> java.util.Objects.requireNonNull(embeddingModelsOverride);
                case "SHOW MATERIALIZATIONS" -> CatalogMaterializationMetadataFlightTest.materializations(
                        emptyMaterializations, wrongMaterializationName);
                case "SHOW STREAMS" -> streams(false);
                case "DESCRIBE STREAM \"orders-stream\"" -> streams(true);
                case "SHOW INDEXES FROM \"lake\".\"raw\".\"items\"" -> indexes();
                case "SHOW INDEXES FROM \"lake\".\"raw\".\"items\" WITH STATUS" -> indexStatuses();
                case "SHOW BRANCHES ON \"lake\".\"raw\".\"items\"" ->
                    new Data(List.of("name", "snapshot_id", "min_snapshots_to_keep"), List.of(List.of("main", 7L, 2)));
                case "SHOW TAGS ON \"lake\".\"raw\".\"items\"" ->
                    new Data(List.of("name", "snapshot_id"), List.of(List.of("stable", 7L)));
                case "DESCRIBE CATALOG \"lake\"" -> new Data(List.of("catalog_name", "catalog_type", "provider",
                        "catalog_state", "revision"), List.of(List.of("lake", "ICEBERG", "iceberg", "ACTIVE", 3L)));
                default -> throw new IllegalArgumentException("Unexpected legitimate metadata statement");
            };
        }

        private Data streams(boolean describe) {
            var columns = new ArrayList<>(List.of("stream_name", "tenant_id", "state", "target_table",
                    "source_format", "created_at"));
            var row = new ArrayList<Object>(List.of("orders-stream", "tenant-a", "SUSPENDED", "lake.raw.orders",
                    "debezium-json", "2026-12-01T00:00:00Z"));
            if (describe) {
                columns.addAll(List.of("source_provider", "updated_at", "target_kind", "event_worker_capacity"));
                row.addAll(List.of("kafka", "2026-12-01T00:01:00Z", "EVENT_TABLE", "INACTIVE"));
            }
            return new Data(columns, emptyStreams ? List.of() : List.of(row));
        }

        private Data indexes() {
            return new Data(List.of("index_name", "index_type", "columns", "state", "stale_reason", "created_at",
                    "algorithm", "metric", "index_id", "generation", "build_snapshot_id", "last_indexed_snapshot_id",
                    "updated_at"), emptyIndexes ? List.of() : List.of(java.util.Arrays.asList(
                            "orders_idx", "BLOOM_FILTER", "id", "READY", null, "2026-12-01T00:00:00Z", "", "",
                            "index-id", 3, "snapshot-current", "snapshot-current", "2026-12-01T00:01:00Z")));
        }

        private Data indexStatuses() {
            Data descriptors = indexes();
            if (wrongIndexStatusSchema) return descriptors;
            var columns = new ArrayList<>(descriptors.columns());
            columns.addAll(List.of("current_snapshot_id", "publication_generation", "publication_snapshot_id",
                    "published_at", "freshness_status", "coverage_status", "published_source_objects",
                    "current_files", "covered_files", "coverage_ratio"));
            if (descriptors.rows().isEmpty()) return new Data(columns, List.of());
            var current = new ArrayList<Object>(descriptors.rows().get(0));
            current.addAll(List.of("snapshot-current", 3, "snapshot-current", "2026-12-01T00:01:00Z",
                    "CURRENT_SOURCE", "PARTIAL", 1L, 2L, 1L, wrongIndexStatusRatio ? "0.5" : 0.5));
            var restricted = new ArrayList<Object>(descriptors.rows().get(0));
            restricted.set(0, "restricted_idx");
            restricted.set(8, "restricted-index-id");
            restricted.addAll(java.util.Arrays.asList(null, null, null, null, "RESTRICTED", "UNKNOWN",
                    null, null, null, null));
            return new Data(columns, List.of(current, restricted));
        }

        private Data tableControls() {
            return new Data(List.of("catalog_name", "schema_name", "table_name", "ownership_mode", "state",
                    "table_id", "format", "format_table_uuid", "version_token", "metadata_revision", "provenance",
                    "updated_at", "stats_version", "stats_row_count", "stats_data_size", "stats_computed_at"),
                    emptyTableControls ? List.of() : List.of(
                            java.util.Arrays.asList("lake", "raw", "observed", "OBSERVED", null, null, null, null,
                                    null, 0L, "DISCOVERED", null, -1L, -1L, -1L, null),
                            List.of("lake", "raw", "managed", "MANAGED", "ACTIVE", "table-id", "ICEBERG",
                                    "table-uuid", "snapshot-version", 3L, "CREATED", "2026-12-01T00:00:00Z",
                                    0L, 7L, 700L, "2026-12-01T00:00:00Z")));
        }

        private Data stages(boolean describe) {
            var columns = new ArrayList<>(List.of("name", "type", "url", "storage_profile",
                    "directory_enabled", "comment", "owner"));
            var stage = new ArrayList<Object>(List.of("media", "EXTERNAL", "s3://acme/media", "profile",
                    true, "", "alice"));
            if (describe) {
                columns.addAll(List.of("created_at", "updated_at"));
                stage.addAll(List.of("2026-11-30T00:00:00Z", "2026-12-01T00:00:00Z"));
                return new Data(columns, List.of(stage));
            }
            return new Data(columns, emptyFileSpaces ? List.of() : List.of(stage,
                    List.of("scratch", "INTERNAL", "", "", false, "", "alice")));
        }

        private Data volumes(boolean describe) {
            var columns = new ArrayList<>(List.of("name", "type", "storage_profile", "location", "comment", "owner"));
            var volume = new ArrayList<Object>(List.of("landing", "EXTERNAL", "profile", "oss://acme/media", "", "alice"));
            if (describe) {
                columns.addAll(List.of("created_at", "updated_at"));
                volume.addAll(List.of("2026-11-30T00:00:00Z", "2026-12-01T00:00:00Z"));
            }
            return new Data(columns, !describe && emptyFileSpaces ? List.of() : List.of(volume));
        }

        private static Data names(String column, String... names) {
            return new Data(List.of(column), java.util.Arrays.stream(names)
                    .map(name -> List.<Object>of(name)).toList());
        }

        private final class Producer extends NoOpFlightProducer {
            @Override
            public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
                Query query = queries.get(new String(ticket.getBytes(), StandardCharsets.UTF_8));
                listener.setOnCancelHandler(streamCancelled::countDown);
                writer.execute(() -> write(query, listener));
            }

            private void write(Query query, ServerStreamListener listener) {
                FieldVector[] vectors = query.data.columns().stream().map(name -> {
                    Integer type = query.data.declaredTypes().get(name);
                    if (type != null) {
                        return switch (type) {
                            case Types.BIGINT -> new BigIntVector(name, allocator);
                            case Types.INTEGER -> new IntVector(name, allocator);
                            case Types.BOOLEAN -> new BitVector(name, allocator);
                            case Types.VARCHAR -> new VarCharVector(name, allocator);
                            default -> throw new IllegalArgumentException("Unexpected declared test column type");
                        };
                    }
                    return switch (name) {
                        case "revision", "snapshot_id", "parent_id", "schema_id", "file_size_in_bytes", "length",
                                "record_count", "metadata_revision", "stats_version", "stats_row_count", "stats_data_size",
                                "published_source_objects", "current_files", "covered_files", "definition_revision",
                                "active_attempt_definition_revision", "active_attempt_base_object_revision",
                                "published_definition_revision", "schedule_version" -> new BigIntVector(name, allocator);
                        case "object_revision" -> wrongMaterializationRevision
                                ? new VarCharVector(name, allocator) : new BigIntVector(name, allocator);
                        case "partition_spec_id", "generation", "min_snapshots_to_keep", "publication_generation",
                                "consecutive_failures" -> new IntVector(name, allocator);
                        case "coverage_ratio" -> wrongIndexStatusRatio
                                ? new VarCharVector(name, allocator) : new Float8Vector(name, allocator);
                        case "region" -> wrongStorageProfileRegionType
                                ? new IntVector(name, allocator) : new VarCharVector(name, allocator);
                        case "lower_bound" -> new VarBinaryVector(name, allocator);
                        case "directory_enabled", "active_attempt_matches_current_revision", "published_readable"
                                -> new BitVector(name, allocator);
                        default -> new VarCharVector(name, allocator);
                    };
                }).toArray(FieldVector[]::new);
                try (var root = VectorSchemaRoot.of(vectors)) {
                    root.allocateNew();
                    listener.start(root);
                    for (int row = 0; row < query.data.rows().size(); row++) {
                        for (int column = 0; column < vectors.length; column++) {
                            Object value = query.data.rows().get(row).get(column);
                            writeValue(vectors[column], row, value);
                        }
                    }
                    root.setRowCount(query.data.rows().size());
                    listener.putNext();
                    if (leaveOpen) {
                        if (!streamCancelled.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Owned Flight stream was not cancelled");
                        }
                        return;
                    }
                    query.sent = true;
                    listener.completed();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    listener.error(interrupted);
                } catch (RuntimeException failure) {
                    listener.error(failure);
                }
            }
        }

        private static void writeValue(FieldVector vector, int row, Object value) {
            if (vector instanceof BigIntVector longs) {
                if (value == null) longs.setNull(row);
                else longs.setSafe(row, (Long) value);
            } else if (vector instanceof IntVector integers) {
                if (value == null) integers.setNull(row);
                else integers.setSafe(row, (Integer) value);
            } else if (vector instanceof Float8Vector doubles) {
                if (value == null) doubles.setNull(row);
                else doubles.setSafe(row, (Double) value);
            } else if (vector instanceof VarBinaryVector binary) {
                binary.setSafe(row, (byte[]) value);
            } else if (vector instanceof BitVector bits) {
                if (value == null) bits.setNull(row);
                else bits.setSafe(row, (Boolean) value ? 1 : 0);
            } else if (vector instanceof VarCharVector text) {
                if (value == null) text.setNull(row);
                else text.setSafe(row, ((String) value).getBytes(StandardCharsets.UTF_8));
            } else {
                throw new IllegalStateException("Unexpected test vector");
            }
        }

        private static void reply(HttpExchange exchange, int status, Object value) throws IOException {
            byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (exchange) {
                exchange.getResponseBody().write(bytes);
            }
        }

        @Override
        public void close() throws Exception {
            http.stop(0);
            flight.close();
            writer.shutdownNow();
            assertThat(writer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            allocator.close();
        }
    }
}
