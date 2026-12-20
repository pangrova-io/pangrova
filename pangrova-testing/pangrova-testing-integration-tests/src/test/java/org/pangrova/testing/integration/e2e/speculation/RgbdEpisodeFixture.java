package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.pangrova.client.http.enums.FileSpaceKind;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.FileSpace;
import org.pangrova.client.jdbc.PangrovaConnection;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Deterministic packed sensor recordings with independent Python decoding and retrieval checks. */
final class RgbdEpisodeFixture {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String TABLE = "spec_catalog.default.sensor_frames";
    private static final int PIXELS = 8 * 6;
    private static final int FRAME_BYTES = PIXELS * 5;
    private static final List<String> CAMERAS = List.of("front", "wrist");

    private RgbdEpisodeFixture() {}

    static void publish(IndependentLocalProcesses processes, Path directory) throws Exception {
        var schema = new LinkedHashMap<String, String>();
        for (String field : List.of("episode_id VARCHAR", "timestamp_ns BIGINT", "width INTEGER", "height INTEGER",
                "object_path VARCHAR", "object_version VARCHAR", "object_size BIGINT", "object_etag VARCHAR",
                "frame_offset BIGINT", "frame_sha256 VARCHAR", "frame_id BIGINT", "camera_id VARCHAR",
                "label VARCHAR", "action_code INTEGER", "joint_millirad INTEGER", "ax_mm_s2 INTEGER",
                "ay_mm_s2 INTEGER", "az_mm_s2 INTEGER", "gx_mrad_s INTEGER", "gy_mrad_s INTEGER",
                "gz_mrad_s INTEGER", "fx_mpx INTEGER", "fy_mpx INTEGER", "cx_mpx INTEGER", "cy_mpx INTEGER")) {
            var parts = field.split(" ");
            schema.put(parts[0], parts[1]);
        }
        String fields = String.join(", ", schema.entrySet().stream()
                .map(entry -> entry.getKey() + " " + entry.getValue()).toList());
        processes.command("CREATE TABLE " + TABLE + " (" + fields + ")", FLIGHT);
        processes.command("CREATE TABLE lance_pilot.default.frame_features (frame_id BIGINT, embedding VECTOR(4))",
                FLIGHT);
        insert(processes, directory, schema.size());
        publishSnapshot(processes, TABLE, "rgbd_training", schema);
    }

    /** Replay an independently packed drive. Keep each clock and the executed motion, without inventing commands. */
    static void publishDrive(IndependentLocalProcesses processes, Path directory) throws Exception {
        String table = "spec_catalog.default.drive_frames";
        var schema = new LinkedHashMap<String, String>();
        for (String field : List.of("episode_id VARCHAR", "timestamp_ns BIGINT", "width INTEGER", "height INTEGER",
                "object_path VARCHAR", "object_version VARCHAR", "object_size BIGINT", "object_etag VARCHAR",
                "frame_offset BIGINT", "frame_sha256 VARCHAR", "frame_id BIGINT", "camera_id VARCHAR",
                "depth_timestamp_ns BIGINT", "imu_timestamp_ns BIGINT", "label VARCHAR",
                "forward_mm_s INTEGER", "turn_mrad_s INTEGER", "heading_mrad INTEGER",
                "ax_mm_s2 INTEGER", "ay_mm_s2 INTEGER", "az_mm_s2 INTEGER",
                "gx_mrad_s INTEGER", "gy_mrad_s INTEGER", "gz_mrad_s INTEGER",
                "fx_mpx INTEGER", "fy_mpx INTEGER", "cx_mpx INTEGER", "cy_mpx INTEGER")) {
            var parts = field.split(" ");
            schema.put(parts[0], parts[1]);
        }
        var source = directory.resolve("drive.json");
        assertThat(Files.size(source)).isBetween(1L, 64L * 1024);
        var frames = JsonMapperFactory.reader().readTree(Files.readString(source));
        assertThat(frames.isArray()).isTrue();
        assertThat(frames.size()).isEqualTo(3);
        String fields = String.join(", ", schema.entrySet().stream()
                .map(entry -> entry.getKey() + " " + entry.getValue()).toList());
        processes.command("CREATE TABLE " + table + " (" + fields + ")", FLIGHT);
        processes.command("CREATE TABLE lance_pilot.default.drive_features (frame_id BIGINT, embedding VECTOR(4))",
                FLIGHT);
        var space = new FileSpace(FileSpaceKind.STAGE, "spec_catalog", "default", "landing");
        var tuple = "(" + String.join(",", Collections.nCopies(schema.size(), "?")) + ")";
        var sql = "INSERT INTO " + table + " VALUES " + String.join(",", Collections.nCopies(frames.size(), tuple));
        try (var connection = processes.openJdbc();
                var files = connection.unwrap(PangrovaConnection.class).files(processes.fileTransportConfig());
                var statement = connection.prepareStatement(sql)) {
            int parameter = 1;
            for (int i = 0; i < frames.size(); i++) {
                var frame = frames.get(i);
                assertThat(frame.required("frame_id").longValue()).isEqualTo(i);
                Path file = directory.resolve(i + ".rgbd");
                long length = Files.size(file);
                assertThat(length).isBetween(1L, 16L << 20);
                assertThat(length).isEqualTo(5L * frame.required("width").intValue()
                        * frame.required("height").intValue());
                String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(Files.readAllBytes(file)));
                assertThat(digest).isEqualTo(frame.required("frame_sha256").textValue());
                String path = "drive/" + i + ".rgbd";
                var version = files.putFile(new FileLocation(space, path), file, length);
                for (var column : schema.entrySet()) {
                    Object value = switch (column.getKey()) {
                        case "object_path" -> path;
                        case "object_version" -> version.version();
                        case "object_size" -> version.size();
                        case "object_etag" -> version.etag();
                        case "frame_offset" -> 0L;
                        default -> {
                            var cell = frame.required(column.getKey());
                            yield switch (column.getValue()) {
                                case "VARCHAR" -> cell.textValue();
                                case "BIGINT" -> cell.longValue();
                                case "INTEGER" -> cell.intValue();
                                default -> throw new AssertionError(column);
                            };
                        }
                    };
                    statement.setObject(parameter++, value);
                }
            }
            statement.execute();
        }
        publishSnapshot(processes, table, "drive_training", schema);
    }

    private static void publishSnapshot(IndependentLocalProcesses processes, String table, String name,
            Map<String, String> schema) throws Exception {
        long snapshot = IndependentMaterializedDatasetE2ETest.snapshot(processes, table);
        String dataset = "spec_catalog.default." + name;
        var definition = JsonMapperFactory.writer().writeValueAsString(Map.of(
                "source_snapshots", Map.of(table, Long.toString(snapshot)), "source_query", "SELECT * FROM " + table,
                "schema", schema, "lineage", List.of(table), "read_strategy", "MATERIALIZED",
                "retention_until_epoch_ms", Instant.now().plusSeconds(1800).toEpochMilli()));
        processes.query("CREATE TRAINING DATASET " + dataset + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + dataset + " PUBLISH VERSION 1", FLIGHT);
        try (var http = processes.coordinatorClientBuilder().build()) {
            var id = new DatasetVersionId("spec_catalog", "default", name, 1);
            Awaitility.await().atMost(Duration.ofMinutes(3)).until(() ->
                    http.trainingDatasets().versionStatus(id).state() == DatasetVersionState.PUBLISHED);
        }
        org.slf4j.LoggerFactory.getLogger(RgbdEpisodeFixture.class).info("RGB-D source snapshot={} table={}",
                snapshot, table);
    }

    private static void insert(IndependentLocalProcesses processes, Path directory, int fields) throws Exception {
        var space = new FileSpace(FileSpaceKind.STAGE, "spec_catalog", "default", "landing");
        var tuple = "(" + String.join(",", Collections.nCopies(fields, "?")) + ")";
        var sql = "INSERT INTO " + TABLE + " VALUES " + String.join(",", Collections.nCopies(12, tuple));
        try (var connection = processes.openJdbc();
                var files = connection.unwrap(PangrovaConnection.class).files(processes.fileTransportConfig());
                var statement = connection.prepareStatement(sql)) {
            int index = 1;
            for (int episode = 0; episode < 2; episode++) {
                for (int camera = 0; camera < CAMERAS.size(); camera++) {
                    String path = "frames/" + episode + "/" + CAMERAS.get(camera) + ".bin";
                    var media = recording(episode, camera);
                    var file = Files.write(directory.resolve(episode + "-" + camera + ".bin"), media);
                    var version = files.putFile(new FileLocation(space, path), file, media.length);
                    for (int tick = 0; tick < 3; tick++) {
                        int offset = tick * FRAME_BYTES;
                        var digest = MessageDigest.getInstance("SHA-256");
                        digest.update(media, offset, FRAME_BYTES);
                        long timestamp = 9_007_199_254_741_101L + episode * 1_000_000_000L + tick * 100_000_000L;
                        var row = List.of("ep_" + episode, timestamp, 8, 6, path, version.version(), version.size(),
                                version.etag(), offset, HexFormat.of().formatHex(digest.digest()),
                                episode * 6 + tick * 2 + camera, CAMERAS.get(camera), tick == 0 ? "start" : "sample",
                                episode * 3 + tick, 1000 + episode * 10 + tick, tick, -tick, 9807, 3, episode, -2,
                                7200 + camera, 7300 + camera, 4000, 3000);
                        assertThat(row).hasSize(fields);
                        for (Object value : row) statement.setObject(index++, value);
                    }
                }
            }
            statement.execute();
        }
    }

    private static byte[] recording(int episode, int camera) {
        var bytes = ByteBuffer.allocate(3 * FRAME_BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (int tick = 0; tick < 3; tick++) {
            int base = episode * 50 + tick * 11 + camera * 5;
            for (int i = 0; i < PIXELS * 3; i++) bytes.put((byte) (base + i));
            for (int i = 0; i < PIXELS; i++) bytes.putShort((short) (1025 + base + i * 97));
        }
        return bytes.array();
    }
}
