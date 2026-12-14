package org.pangrova.coordinator.query.execution;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.syntax.TimeTravelSqlClauses;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OfficialRankedSqlTest {
    private static final String SOURCE = " FROM lake.db.records";
    private static final String SEARCH = "SELECT id, body, lance_bm25(body, 'rarebird') AS _score";
    private static final String ORDER = " ORDER BY _score DESC LIMIT 3";

    @Test
    void bindsOnlyTheDeclaredSearchProjectionAndLiteralQuery() {
        var text = ranked(SEARCH + SOURCE + ORDER);
        assertThat(text.sourceSql()).isEqualTo("SELECT id, body FROM lake.db.records");
        assertThat(text.intent(17).getFieldId()).isEqualTo(17);
        assertThat(text.intent(17).getQuery().getText().getText()).isEqualTo("rarebird");
        assertThat(text.intent(17).getQuery().getText().getLimit()).isEqualTo(3);
        var vector = ranked("SELECT id, embedding, lance_ivf_flat_l2(embedding, ARRAY[0, 1, -2.5, 4]) AS _distance"
                + SOURCE + " ORDER BY _distance ASC LIMIT 1");
        assertThat(vector.intent(9).getQuery().getVector().getValuesList()).containsExactly(0f, 1f, -2.5f, 4f);
        assertThat(vector.intent(9).getSpec().getVector().getDimensions()).isEqualTo(4);
        var another = ranked("SELECT embedding, lance_ivf_flat_l2(embedding, ARRAY[1, 2, 3]) AS _distance"
                + SOURCE + " ORDER BY _distance LIMIT 1");
        assertThat(another.intent(9).getSpec().getVector().getDimensions()).isEqualTo(3);
        assertThat(OfficialRankedSql.match(parse("SELECT id, body" + SOURCE))).isEmpty();
    }

    @Test
    void refusesLossyRewritesAndUnboundedRanks() {
        for (var sql : java.util.List.of(SEARCH + SOURCE, SEARCH + SOURCE + ORDER + " OFFSET 1",
                SEARCH + SOURCE + " WHERE id = 1" + ORDER, SEARCH + SOURCE + ORDER.replace("DESC", "ASC"),
                SEARCH + SOURCE + ORDER.replace("3", "4097"), SEARCH + SOURCE + ORDER.replace("3", "0"),
                SEARCH + SOURCE + " AS d" + ORDER, SEARCH.replace("id, body,", "id,") + SOURCE + ORDER,
                SEARCH.replace("id,", "body,") + SOURCE + ORDER, SEARCH.replace("'rarebird'", "id") + SOURCE + ORDER,
                "SELECT id, embedding, lance_ivf_flat_l2(embedding, ARRAY[1, id]) AS _distance"
                        + SOURCE + " ORDER BY _distance LIMIT 1")) {
            var query = parse(sql);
            assertThatThrownBy(() -> OfficialRankedSql.match(query)).as(sql)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static OfficialRankedSql ranked(String sql) {
        return OfficialRankedSql.match(parse(sql)).orElseThrow();
    }

    private static Query parse(String sql) {
        return (Query) TimeTravelSqlClauses.extract(sql).statement();
    }
}
