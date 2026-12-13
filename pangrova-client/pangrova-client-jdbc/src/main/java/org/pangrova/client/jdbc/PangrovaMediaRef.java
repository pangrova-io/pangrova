package org.pangrova.client.jdbc;

import org.pangrova.client.http.MediaRef;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;

import java.nio.channels.SeekableByteChannel;
import java.sql.SQLException;
import java.sql.SQLDataException;
import java.time.Duration;
import java.util.Optional;

/** JDBC exception mapping for a versioned Blob owned by this connection's HTTP client. */
public final class PangrovaMediaRef {
    private static final Duration WINDOW_TIMEOUT = Duration.ofMinutes(30);
    private final MediaRef media;

    private PangrovaMediaRef(MediaRef media) {
        this.media = media;
    }

    static Optional<PangrovaMediaRef> resolve(PangrovaConnection connection, String catalog, String schema,
            String table, String column, long version, long rowId) throws SQLException {
        try {
            return connection.restClient().mediaRef(catalog, schema, table, column, version, rowId,
                    connection.sessionDefaults(), WINDOW_TIMEOUT).map(PangrovaMediaRef::new);
        } catch (IllegalArgumentException | PangrovaProtocolException invalid) {
            throw new SQLDataException(invalid.getMessage(), invalid);
        } catch (PangrovaClientException | IllegalStateException failure) {
            throw JdbcExceptions.toSqlException(failure);
        }
    }

    public long size() { return media.size(); }

    public String manifestSha256() { return media.manifestSha256(); }

    /** Read one exact window of up to 65,536 bytes. */
    public byte[] readAt(long offset, int length) throws SQLException {
        try {
            return media.readAt(offset, length);
        } catch (IllegalArgumentException | PangrovaProtocolException invalid) {
            throw new SQLDataException(invalid.getMessage(), invalid);
        } catch (PangrovaClientException | IllegalStateException failure) {
            throw JdbcExceptions.toSqlException(failure);
        }
    }

    /** Each read-only cursor owns its independent position and borrows the connection. */
    public SeekableByteChannel open() { return media.open(); }
}
