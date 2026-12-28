package org.pangrova.server.coordinator.governance;

import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.api.quality.QualityReadRequest;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QualityReadSqlTest {

    private static final UUID TABLE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");

    @Test
    void rendersCountsQueryAgainstExactQuotedTarget() {
        String sql = QualityReadSql.render(request("amount > 100", QualityQueryType.COUNTS));

        assertThat(sql).contains("COUNT(*) AS \"total_rows\"", "IS NOT TRUE", "failed_rows",
                "\"catalog\".\"schema\".\"orders\"");
    }

    @Test
    void rendersBoundedSampleQuery() {
        String sql = QualityReadSql.render(request("label = 'drop; -- /* union'", QualityQueryType.SAMPLES));

        assertThat(sql).contains("SELECT *", "IS NOT TRUE", "LIMIT " + QualityQueryResult.MAX_SAMPLES,
                "\"catalog\".\"schema\".\"orders\"");
    }

    @Test
    void rejectsStatementEscapesAndUnboundParameters() {
        List<String> rejected = List.of("amount > 0; DROP TABLE schema.orders", "amount = ?",
                "amount > 0) UNION SELECT TRUE --", "amount > 0) WHERE TRUE --");
        for (String expression : rejected) {
            assertThatThrownBy(() -> QualityReadSql.render(request(expression, QualityQueryType.COUNTS)))
                    .isInstanceOf(GovernanceQueryException.class);
        }
    }

    private static QualityReadRequest request(String expression, QualityQueryType type) {
        return new QualityReadRequest(17L, "catalog", "schema", "orders", TABLE_ID,
                expression, type, java.util.Map.of());
    }
}
