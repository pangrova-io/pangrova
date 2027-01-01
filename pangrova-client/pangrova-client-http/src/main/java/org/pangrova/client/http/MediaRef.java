package org.pangrova.client.http;

import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.sql.Types;
import java.util.Base64;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A versioned Blob on an open HTTP client. Only explicitly selected ranges cross the wire. */
public final class MediaRef {
    public static final int WINDOW_BYTES = 65_536;
    private static final List<String> COLUMNS = List.of("is_null", "size_bytes", "data_base64", "manifest_sha256");
    private static final List<Integer> COLUMN_TYPES =
            List.of(Types.BOOLEAN, Types.BIGINT, Types.VARCHAR, Types.VARCHAR);
    private final Cell cell;
    private final long size;
    private final String manifest;

    private MediaRef(Cell cell, Page descriptor) {
        this.cell = cell;
        this.size = descriptor.size();
        this.manifest = descriptor.manifest();
    }

    static Optional<MediaRef> resolve(QueryClient client, String catalog, String schema, String table,
            String column, long version, long rowId, Map<String, String> session, Duration timeout) {
        if (catalog == null || catalog.isBlank() || catalog.indexOf('\0') >= 0
                || schema == null || schema.isBlank() || schema.contains(".")
                || table == null || table.isBlank() || table.contains(".")
                || column == null || column.isBlank() || version <= 0 || rowId < 0) {
            throw new IllegalArgumentException("Invalid Blob cell");
        }
        String sql = "CALL " + CatalogMetadataClient.identifier(catalog) + ".read_blob(?, ?, ?, ?, ?, ?)";
        var cell = new Cell(new CatalogMetadataClient(client), sql, schema + "." + table, column,
                version, rowId, Map.copyOf(session), timeout);
        return cell.fetch(0, 0).map(page -> new MediaRef(cell, page));
    }

    /** Byte count of the selected value. */
    public long size() { return size; }

    /** SHA-256 identity of the published manifest, in lowercase hexadecimal. */
    public String manifestSha256() { return manifest; }

    /** Fetch exactly one range of at most 65,536 bytes using a zero-based offset. */
    public byte[] readAt(long offset, int length) {
        if (offset < 0 || offset > size || length < 0 || length > WINDOW_BYTES || length > size - offset) {
            throw new IllegalArgumentException("Invalid Blob range");
        }
        // An explicit empty range is still a versioned read; unlike a channel at EOF, it must join the original query.
        var page = cell.fetch(offset, length).orElseThrow(() -> invalid("Missing Blob value"));
        return page.checkedBytes(size, manifest);
    }

    /** Open an independent read-only cursor. Closing it leaves the connection and other cursors open. */
    public SeekableByteChannel open() { return new Cursor(); }

    private record Cell(CatalogMetadataClient queries, String sql, String table, String column,
            long version, long rowId, Map<String, String> session, Duration timeout) {
        Optional<Page> fetch(long offset, int length) {
            String bound = SqlParameters.bind(sql, List.of(table, column, version, rowId, offset, length));
            var plan = new CatalogMetadataPlan<>(bound, CatalogMetadataPlan.ConnectorSchema.INSTANCE,
                    (row, columns) -> {
                        requireWindowColumns(columns);
                        return decode(row.value(0), row.value(1), row.value(2), row.value(3), offset, length);
                    }, ignored -> true);
            try (var result = queries.open(plan, new QueryObservation(timeout), session)) {
                if (!result.next()) throw invalid("Missing Blob window");
                var page = result.row();
                if (result.next()) throw invalid("Multiple Blob windows");
                result.awaitDrained();
                return page;
            }
        }
    }

    private static PangrovaProtocolException invalid(String message) {
        return new PangrovaProtocolException("INVALID_BLOB_WINDOW", message, -1);
    }

    static void requireWindowColumns(List<ColumnDescriptor> schema) {
        if (schema.size() != COLUMNS.size()) throw invalid("Invalid Blob window columns");
        for (int i = 0; i < COLUMNS.size(); i++) {
            if (!COLUMNS.get(i).equalsIgnoreCase(schema.get(i).name())
                    || schema.get(i).sqlType() != COLUMN_TYPES.get(i)) {
                throw invalid("Invalid Blob window column " + COLUMNS.get(i));
            }
        }
    }

    record Page(long size, String manifest, byte[] bytes) {
        byte[] checkedBytes(long expectedSize, String expectedManifest) {
            if (size != expectedSize || !manifest.equals(expectedManifest)) {
                throw invalid("Blob manifest or size changed");
            }
            return bytes;
        }
    }

    static Optional<Page> decode(Object absent, Object size, Object data, Object identity,
            long offset, int length) {
        if (offset < 0 || length < 0 || length > WINDOW_BYTES || !(identity instanceof String manifest)
                || !manifest.matches("[0-9a-f]{64}")) {
            throw invalid("Invalid Blob manifest");
        }
        if (Boolean.TRUE.equals(absent) && size == null && data == null && offset == 0 && length == 0) {
            return Optional.empty();
        }
        if (!Boolean.FALSE.equals(absent) || !(size instanceof Long bytes) || bytes < offset
                || length > bytes - offset || !(data instanceof String encoded)
                || encoded.length() != 4 * ((length + 2) / 3)) {
            throw invalid("Invalid Blob window");
        }
        try {
            byte[] payload = Base64.getDecoder().decode(encoded);
            if (payload.length != length) throw invalid("Truncated Blob window");
            return Optional.of(new Page(bytes, manifest, payload));
        } catch (IllegalArgumentException malformed) {
            throw new PangrovaProtocolException("INVALID_BLOB_WINDOW", "Invalid Blob encoding", -1, malformed);
        }
    }

    private final class Cursor implements SeekableByteChannel {
        private boolean open = true;
        private long position;

        private void checkOpen() throws ClosedChannelException {
            if (!open) throw new ClosedChannelException();
        }

        @Override public synchronized boolean isOpen() { return open; }
        @Override public synchronized void close() { open = false; }
        @Override public synchronized long size() throws IOException {
            checkOpen();
            return size;
        }
        @Override public synchronized long position() throws IOException {
            checkOpen();
            return position;
        }

        @Override public synchronized SeekableByteChannel position(long next) throws IOException {
            checkOpen();
            if (next < 0) throw new IllegalArgumentException("Negative Blob position");
            position = next;
            return this;
        }

        @Override public synchronized int read(ByteBuffer target) throws IOException {
            checkOpen();
            if (target.isReadOnly()) throw new ReadOnlyBufferException();
            if (!target.hasRemaining()) return 0;
            if (position >= size) return -1;
            int count = (int) Math.min(size - position, Math.min(WINDOW_BYTES, target.remaining()));
            try {
                target.put(readAt(position, count));
            } catch (org.pangrova.common.client.exception.PangrovaClientException | IllegalStateException failure) {
                throw new IOException("Blob read failed", failure);
            }
            position += count;
            return count;
        }

        @Override public synchronized int write(ByteBuffer source) throws IOException {
            checkOpen();
            throw new NonWritableChannelException();
        }

        @Override public synchronized SeekableByteChannel truncate(long length) throws IOException {
            checkOpen();
            throw new NonWritableChannelException();
        }
    }
}
