package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;
import org.pangrova.client.http.FileTransportConfig;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.enums.FileSpaceKind;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.FileSpace;
import org.pangrova.common.client.dataset.DatasetVersionId;

import java.net.URI;
import java.sql.SQLException;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcDataAccessTest {
    @Test
    void retainedFacadesCannotAdmitAnyOperationAfterConnectionClose() throws Exception {
        var config = FileTransportConfig.secure(Set.of(URI.create("https://localhost:9043")));
        var path = new FileLocation(new FileSpace(FileSpaceKind.STAGE, "lake", "raw", "landing"), "item.bin");
        try (var connection = new PangrovaConnection(PangrovaRestClient.builder()
                .coordinatorHost("localhost").coordinatorPort(8080).build(), "lake")) {
            var catalog = connection.catalogMetadata();
            var diagnostics = connection.queryDiagnostics();
            var datasets = connection.trainingDatasets();
            var stages = connection.stageImports();
            var files = connection.files(config);
            connection.close();
            assertThatThrownBy(connection::catalogMetadata).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> catalog.listCatalogs(java.time.Duration.ofSeconds(1)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("admission is closed");
            assertThatThrownBy(connection::queryDiagnostics).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> diagnostics.history(UUID.randomUUID().toString()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("admission is closed");
            assertThatThrownBy(connection::trainingDatasets).isInstanceOf(SQLException.class);
            assertThatThrownBy(connection::stageImports).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> connection.files(config)).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> datasets.versionStatus(new DatasetVersionId("lake", "raw", "items", 1)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("admission is closed");
            assertThatThrownBy(() -> stages.status(UUID.randomUUID()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("admission is closed");
            assertThatThrownBy(() -> files.stat(path))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("FILE client is closed");
        }
    }
}
