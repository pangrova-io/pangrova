package org.pangrova.client.jdbc;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLDataException;
import java.sql.Types;
import java.util.Base64;
import java.util.List;
import java.util.Optional;

/** A versioned Blob on an open JDBC connection. Only explicitly selected ranges cross the wire. */
public final class PangrovaMediaRef {
    private static final int WINDOW = 65536;
    private static final List<String> COLUMNS = List.of("is_null", "size_bytes", "data_base64", "manifest_sha256");
    private static final List<Integer> COLUMN_TYPES =
            List.of(Types.BOOLEAN, Types.BIGINT, Types.VARCHAR, Types.VARCHAR);
    private final Cell cell;
    private final long size;
    private final String manifest;

    private PangrovaMediaRef(Cell cell, Page descriptor) {
        this.cell = cell;
        this.size = descriptor.size();
        this.manifest = descriptor.manifest();
    }

    static Optional<PangrovaMediaRef> resolve(PangrovaConnection connection, String catalog, String schema,
            String table, String column, long version, long rowId) throws SQLException {
        if (catalog == null || catalog.isBlank() || catalog.indexOf('\0') >= 0
                || schema == null || schema.isBlank() || schema.contains(".")
                || table == null || table.isBlank() || table.contains(".")
                || column == null || column.isBlank() || version <= 0 || rowId < 0) {
            throw new SQLDataException("Invalid Blob cell");
        }
        String sql = "CALL \"" + catalog.replace("\"", "\"\"") + "\".read_blob(?, ?, ?, ?, ?, ?)";
        var cell = new Cell(connection, sql, schema + "." + table, column, version, rowId);
        return cell.fetch(0, 0).map(page -> new PangrovaMediaRef(cell, page));
    }

    /** Byte count of the selected value. */
    public long size() { return size; }

    /** SHA-256 identity of the published manifest, in lowercase hexadecimal. */
    public String manifestSha256() { return manifest; }

    /** Fetch exactly one range of at most 65,536 bytes using a zero-based offset. */
    public byte[] readAt(long offset, int length) throws SQLException {
        if (offset < 0 || offset > size || length < 0 || length > WINDOW || length > size - offset) {
            throw new SQLDataException("Invalid Blob range");
        }
        if (length == 0) return new byte[0];
        var page = cell.fetch(offset, length).orElseThrow(() -> new SQLDataException("Missing Blob value"));
        return page.checkedBytes(size, manifest);
    }

    /** Open an independent read-only cursor. Closing it leaves the connection and other cursors open. */
    public SeekableByteChannel open() { return new Cursor(); }

    private record Cell(PangrovaConnection connection, String sql, String table, String column,
            long version, long rowId) {
        Optional<Page> fetch(long offset, int length) throws SQLException {
            try (var request = connection.prepareStatement(sql)) {
                request.setString(1, table);
                request.setString(2, column);
                request.setLong(3, version);
                request.setLong(4, rowId);
                request.setLong(5, offset);
                request.setInt(6, length);
                try (var result = request.executeQuery()) {
                    requireWindowColumns(result.getMetaData());
                    if (!result.next()) throw new SQLDataException("Missing Blob window");
                    var page = decode(result.getObject(1), result.getObject(2), result.getString(3),
                            result.getString(4), offset, length);
                    if (result.next()) throw new SQLDataException("Multiple Blob windows");
                    return page;
                }
            }
        }
    }

    /** Validate the published result types before JDBC accessors perform any scalar coercion. */
    static void requireWindowColumns(ResultSetMetaData schema) throws SQLException {
        if (schema.getColumnCount() != COLUMNS.size()) throw new SQLDataException("Invalid Blob window columns");
        for (int i = 0; i < COLUMNS.size(); i++) {
            int column = i + 1;
            if (!COLUMNS.get(i).equalsIgnoreCase(schema.getColumnLabel(column))
                    || schema.getColumnType(column) != COLUMN_TYPES.get(i)) {
                throw new SQLDataException("Invalid Blob window column " + COLUMNS.get(i));
            }
        }
    }

    record Page(long size, String manifest, byte[] bytes) {
        byte[] checkedBytes(long expectedSize, String expectedManifest) throws SQLException {
            if (size != expectedSize || !manifest.equals(expectedManifest)) {
                throw new SQLDataException("Blob manifest or size changed");
            }
            return bytes;
        }
    }

    static Optional<Page> decode(Object absent, Object size, String encoded, String manifest,
            long offset, int length) throws SQLException {
        if (offset < 0 || length < 0 || length > WINDOW || manifest == null
                || !manifest.matches("[0-9a-f]{64}")) {
            throw new SQLDataException("Invalid Blob manifest");
        }
        if (Boolean.TRUE.equals(absent) && size == null && encoded == null && offset == 0 && length == 0) {
            return Optional.empty();
        }
        if (!Boolean.FALSE.equals(absent) || !(size instanceof Long bytes) || bytes < offset
                || length > bytes - offset || encoded == null || encoded.length() != 4 * ((length + 2) / 3)) {
            throw new SQLDataException("Invalid Blob window");
        }
        try {
            byte[] payload = Base64.getDecoder().decode(encoded);
            if (payload.length != length) throw new SQLDataException("Truncated Blob window");
            return Optional.of(new Page(bytes, manifest, payload));
        } catch (IllegalArgumentException malformed) {
            throw new SQLDataException("Invalid Blob encoding", malformed);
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
            int count = (int) Math.min(size - position, Math.min(WINDOW, target.remaining()));
            try {
                target.put(readAt(position, count));
            } catch (SQLException failure) {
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
