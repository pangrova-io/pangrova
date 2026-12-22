package org.pangrova.coordinator.query.execution.phase;

import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.syntax.TimeTravelSqlClauses;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StableTakeSqlTest {
    private static final String SQL = "SELECT score, id, STABLE_TAKE(ARRAY[3,0,3,9223372036854775807]) AS pos "
            + "FROM lake.sales.records FOR VERSION AS OF 5 ORDER BY pos";

    @Test
    void preservesExplicitRevisionAndDuplicateIdsAndBindsOnlyVisibleColumns() {
        var source = TimeTravelSqlClauses.extract(SQL);
        var request = StableTakeSql.match(source).orElseThrow();
        assertThat(request.ids()).containsExactly(3L, 0L, 3L, Long.MAX_VALUE);
        assertThat(request.ordinal()).isEqualTo("pos");
        assertThat(request.version()).isEqualTo(5L);
        assertThat(request.projection().references()).isEqualTo(source.references());
        var projection = (Query) request.projection().statement();
        assertThat(projection.selectItems()).hasSize(2);
        assertThat(projection.orderBy()).isEmpty();
        assertThat(StableTakeSql.match(TimeTravelSqlClauses.extract("SELECT id FROM records"))).isEmpty();
    }

    @Test
    void rejectsUnpinnedForeignOrAmbiguousSelectorsAndOutOfRangeIds() {
        for (String bad : List.of(SQL.replace(" FOR VERSION AS OF 5", ""), SQL.replace("OF 5", "OF 0"),
                SQL.replace("ORDER BY pos", "ORDER BY pos DESC"), SQL.replace("ORDER BY pos", "ORDER BY id"),
                SQL.replace("ORDER BY pos", "WHERE id > 0 ORDER BY pos"), SQL + " LIMIT 1",
                SQL + " OFFSET 1", SQL.replace("ORDER BY pos", "ORDER BY pos, id"),
                SQL.replace(" AS pos", " AS id").replace("ORDER BY pos", "ORDER BY id"),
                SQL.replace("score, id", "score, PoS"), SQL.replace("score, id", "*"),
                SQL.replace("score, id", "score, pos"), SQL.replace("score, id", "id, id"),
                SQL.replace("score, id", "id AS score"), SQL.replace("ARRAY[3", "ARRAY[-1"),
                SQL.replace("ARRAY[3", "ARRAY[null"), SQL.replace("ARRAY[3", "ARRAY[id"),
                SQL.replace("ARRAY[3", "ARRAY[0.25"), SQL.replace("ARRAY[3", "ARRAY[3+4"),
                SQL.replace("ARRAY[3", "ARRAY[" + String.join(",", Collections.nCopies(4096, "0"))))) {
            var parsed = TimeTravelSqlClauses.extract(bad);
            assertThatThrownBy(() -> StableTakeSql.match(parsed)).as(bad).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("STABLE_TAKE");
        }
        assertThatThrownBy(() -> StableTakeSql.match(TimeTravelSqlClauses.extract(
                SQL.replace("9223372036854775807", "9223372036854775808")))).isInstanceOf(RuntimeException.class);
    }
}
