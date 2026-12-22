package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqlParameterBoundariesTest {
    @Test
    void countAndExecutionAgreeAcrossIdentifiersCommentsAndNegativeValues() throws SQLException {
        String sql = "SELECT `x``?`, score-? FROM t -- ?\rWHERE id=?";
        assertThat(SqlParameterSubstitutor.countPlaceholders(sql)).isEqualTo(2);
        assertThat(SqlParameterSubstitutor.substitute(sql, Map.of(1, -3, 2, 11)))
                .isEqualTo("SELECT `x``?`, score- -3 FROM t -- ?\rWHERE id=11");
        assertThatThrownBy(() -> SqlParameterSubstitutor.substitute("SELECT 1", Map.of(1, "extra")))
                .isInstanceOf(SQLException.class).hasMessageContaining("Too many");
    }
}
