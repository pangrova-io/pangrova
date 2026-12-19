package org.pangrova.client.cli;

import org.pangrova.client.http.MediaRef;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;

/** A descriptor or an explicitly selected slice of a published Blob. */
record MediaCommand(Cell cell, Range range) {
    private static final String ACTION = "--media-action";
    private static final String CATALOG = "--media-catalog";
    private static final String SCHEMA = "--media-schema";
    private static final String TABLE = "--media-table";
    private static final String COLUMN = "--media-column";
    private static final String VERSION = "--media-version";
    private static final String ROW_ID = "--media-row-id";
    private static final String MANIFEST = "--media-manifest";
    private static final String OFFSET = "--media-offset";
    private static final String LENGTH = "--media-length";
    private static final String OUTPUT = "--media-output";
    static final Set<String> OPTIONS = Set.of(ACTION, CATALOG, SCHEMA, TABLE, COLUMN, VERSION, ROW_ID,
            MANIFEST, OFFSET, LENGTH, OUTPUT);

    record Cell(String catalog, String schema, String table, String column, long version, long rowId) {}

    record Range(String manifest, long offset, long length, Path output) {}

    record Description(Cell cell, boolean absent, Long sizeBytes, String manifestSha256) {}

    record Receipt(Cell cell, long sizeBytes, String manifestSha256, long offset, long bytes, String sha256) {}

    static MediaCommand parse(Map<String, String> params) {
        if (params.keySet().stream().noneMatch(OPTIONS::contains)) return null;
        boolean read = switch (required(params, ACTION)) {
            case "describe" -> false;
            case "read" -> true;
            default -> throw new IllegalArgumentException("Expected media action describe or read");
        };
        for (String key : params.keySet()) {
            if (PangrovaCli.CONNECTION_OPTIONS.contains(key) || DatasetExportCommand.READ_OPTIONS.contains(key)) {
                continue;
            }
            if (!OPTIONS.contains(key) || !read && Set.of(MANIFEST, OFFSET, LENGTH, OUTPUT).contains(key)) {
                throw new IllegalArgumentException("Media action does not accept " + key);
            }
        }
        var cell = new Cell(required(params, CATALOG), required(params, SCHEMA), required(params, TABLE),
                required(params, COLUMN), coordinate(params, VERSION, 1), coordinate(params, ROW_ID, 0));
        if (!read) return new MediaCommand(cell, null);
        String manifest = required(params, MANIFEST);
        Sha256Digests.requireSha256(manifest, "Blob manifest");
        long offset = coordinate(params, OFFSET, 0);
        long length = coordinate(params, LENGTH, 1);
        if (length > Long.MAX_VALUE - offset) throw new IllegalArgumentException("Media range overflow");
        return new MediaCommand(cell, new Range(manifest, offset, length, Path.of(required(params, OUTPUT))));
    }

    private static String required(Map<String, String> params, String key) {
        String value = params.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing media option " + key);
        return value;
    }

    private static long coordinate(Map<String, String> params, String key, int minimum) {
        String value = required(params, key);
        if (value.matches("0|[1-9][0-9]{0,18}")) {
            long number = Long.parseLong(value);
            if (number >= minimum) return number;
        }
        throw new IllegalArgumentException("Invalid media coordinate " + key);
    }

    Object execute(PangrovaRestClient client, Duration timeout) throws IOException {
        var value = client.mediaRef(cell.catalog(), cell.schema(), cell.table(), cell.column(),
                cell.version(), cell.rowId(), Map.of(), timeout);
        if (range == null) {
            return new Description(cell, value.isEmpty(), value.map(MediaRef::size).orElse(null),
                    value.map(MediaRef::manifestSha256).orElse(null));
        }
        MediaRef media = value.orElseThrow(() -> new IllegalStateException("Cannot read a NULL Blob"));
        if (!media.manifestSha256().equals(range.manifest()) || range.length() > media.size() - range.offset()) {
            throw new IllegalStateException("Media request differs from the published descriptor");
        }
        try (var file = new PrivateResultFile(range.output()); var channel = media.open()) {
            channel.position(range.offset());
            long remaining = range.length();
            var buffer = ByteBuffer.allocate((int) Math.min(remaining, MediaRef.WINDOW_BYTES));
            while (remaining > 0) {
                buffer.clear().limit((int) Math.min(remaining, buffer.capacity()));
                int count = channel.read(buffer);
                if (count <= 0) throw new IOException("Incomplete media read");
                buffer.flip();
                while (buffer.hasRemaining()) {
                    if (file.write(buffer) <= 0) throw new IOException("Incomplete media write");
                }
                remaining -= count;
            }
            var integrity = file.seal();
            if (integrity.bytes() != range.length()) throw new IOException("Media length mismatch");
            file.publish();
            return new Receipt(cell, media.size(), media.manifestSha256(), range.offset(),
                    integrity.bytes(), integrity.sha256());
        }
    }
}
