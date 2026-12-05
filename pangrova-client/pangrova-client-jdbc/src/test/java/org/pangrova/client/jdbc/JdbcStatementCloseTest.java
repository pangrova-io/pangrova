package org.pangrova.client.jdbc;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;

import java.lang.reflect.Field;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("JDBC statement close ordering")
class JdbcStatementCloseTest {

    @Test
    @DisplayName("A refused close leaves an undrained statement open and retryable")
    void undrainedStatementStaysOpenAfterARefusedClose() throws Exception {
        PangrovaStatement statement = createStatement();
        var submission = pendingSubmission(statement);

        assertThatThrownBy(statement::close)
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("has not drained");
        assertThat(statement.isClosed()).isFalse();

        submission.set(null);
        statement.close();
        assertThat(statement.isClosed()).isTrue();
    }

    @SuppressWarnings("unchecked")
    private static AtomicReference<CompletableFuture<QueryExecution>> pendingSubmission(
            PangrovaStatement statement) throws Exception {
        Field field = PangrovaStatement.class.getDeclaredField("submission");
        field.setAccessible(true);
        var submission = (AtomicReference<CompletableFuture<QueryExecution>>) field.get(statement);
        submission.set(new CompletableFuture<>());
        return submission;
    }

    private static PangrovaStatement createStatement() {
        PangrovaRestClient restClient = PangrovaRestClient.builder()
                .coordinatorHost("127.0.0.1")
                .coordinatorPort(1)
                .connectTimeout(Duration.ofSeconds(2))
                .requestTimeout(Duration.ofSeconds(2))
                .build();
        return new PangrovaStatement(new PangrovaConnection(restClient, null));
    }
}
