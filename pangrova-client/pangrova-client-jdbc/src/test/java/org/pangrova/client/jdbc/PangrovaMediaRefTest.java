package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;
import org.pangrova.client.http.PangrovaRestClient;

import java.sql.SQLException;
import java.sql.SQLDataException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PangrovaMediaRefTest {
    @Test
    void rejectsInvalidCoordinatesBeforeTransportAndHonorsConnectionLifetime() throws SQLException {
        try (var connection = new PangrovaConnection(PangrovaRestClient.builder()
                .coordinatorHost("localhost").coordinatorPort(8080).build(), "lake")) {
            assertThatThrownBy(() -> connection.mediaRef("lake", "x.y", "t", "c", 1, 0))
                    .isInstanceOf(SQLDataException.class);
            assertThatThrownBy(() -> connection.mediaRef("lake", "x", "t", "c", 1, -1))
                    .isInstanceOf(SQLDataException.class);
            assertThatThrownBy(() -> connection.mediaRef("lake", "x", "t", "c", 0, 1))
                    .isInstanceOf(SQLDataException.class);
            connection.close();
            assertThatThrownBy(() -> connection.mediaRef("lake", "x", "t", "c", 1, 0))
                    .isInstanceOf(SQLException.class);
        }
    }
}
