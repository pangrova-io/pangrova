package org.pangrova.planner.substrait;

import io.substrait.proto.Plan;
import io.substrait.proto.Rel;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TemporalMatchMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TemporalMatchSqlProtocolTest {
    static final String QUERY = """
            SELECT r.frame_ns, o.obs_id
            FROM (VALUES (CAST(1 AS BIGINT), CAST(9 AS BIGINT)),
                         (CAST(2 AS BIGINT), CAST(30 AS BIGINT))) AS r(episode, frame_ns)
            LEFT ASOF JOIN (VALUES (CAST(1 AS BIGINT), CAST(7 AS BIGINT), CAST(2 AS BIGINT), CAST(10 AS BIGINT)),
                                  (CAST(2 AS BIGINT), CAST(31 AS BIGINT), CAST(1 AS BIGINT), CAST(11 AS BIGINT)))
                    AS o(episode, obs_ns, seq, obs_id)
            MATCH_CONDITION (r.frame_ns >= o.obs_ns)
            ON r.episode = o.episode
            TOLERANCE_NS 5 TIE_BREAK BY (o.seq, o.obs_id)
            """;

    @Test
    void explicitAsofUsesTheSingleNativeMatchDescriptorAndOnlyOptInAllowsFutureRows() throws Exception {
        var compiler = new SqlCompiler();
        var past = temporal(Plan.parseFrom(compiler.compile(QUERY)));
        assertThat(past.getMode()).isEqualTo(TemporalMatchMode.TEMPORAL_MATCH_MODE_AT_OR_BEFORE);
        assertThat(past.getLeftOuter()).isTrue();
        assertThat(past.getToleranceNs()).isEqualTo(5L);
        assertThat(past.getObservationSequenceOrdinal()).isEqualTo(2);
        assertThat(past.getObservationIdOrdinal()).isEqualTo(3);
        assertThat(past.getGroupKeysCount()).isOne();
        var nearest = temporal(Plan.parseFrom(compiler.compile(QUERY + " MODE NEAREST")));
        assertThat(nearest.getMode()).isEqualTo(TemporalMatchMode.TEMPORAL_MATCH_MODE_NEAREST);
    }

    @Test
    void wrongMatchDirectionAndCrossInputTieIdsFailClosed() {
        var compiler = new SqlCompiler();
        assertThatThrownBy(() -> compiler.compile(QUERY.replace(">= o.obs_ns", "<= o.obs_ns")))
                .hasMessageContaining("ASOF");
        assertThatThrownBy(() -> compiler.compile(QUERY.replace("o.seq, o.obs_id", "r.frame_ns, o.obs_id")))
                .hasMessageContaining("ASOF");
    }

    @Test
    void correlatedExistsCannotDiscardTheAsOfMatchPredicate() {
        String correlated = QUERY + """
                WHERE EXISTS (
                    SELECT 1 FROM (VALUES (CAST(2 AS BIGINT))) AS allowed(episode)
                    WHERE allowed.episode = r.episode
                )
                """;
        assertThatThrownBy(() -> new SqlCompiler().compile(correlated))
                .hasMessageContaining("ASOF");
    }

    private static org.pangrova.protocol.v2.TemporalMatchDetail temporal(Plan plan) throws Exception {
        var root = plan.getRelations(0).getRoot().getInput();
        var matches = SubstraitRelationLayout.describeTree(root).relations().stream()
                .filter(Rel::hasExtensionMulti).toList();
        assertThat(matches).hasSize(1);
        return matches.get(0).getExtensionMulti().getDetail().unpack(RelationDetailEnvelope.class)
                .getTemporalMatch();
    }
}
