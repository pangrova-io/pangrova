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
    void explicitResourceBudgetKeepsV1AndV2DistinctInAuthorizedWirePlan() throws Exception {
        var compiler = new SqlCompiler();
        var ordinary = Plan.parseFrom(compiler.compile(QUERY));
        var v2 = Plan.parseFrom(compiler.compile(QUERY + " RESOURCE_BUDGET (70000, 83886080)"));
        assertThat(org.pangrova.protocol.substrait.TemporalResourceAdmission.sections(ordinary)).isEmpty();
        assertThat(org.pangrova.protocol.substrait.TemporalResourceAdmission.sections(v2)).singleElement()
                .satisfies(detail -> {
                    assertThat(detail.getMaxInputRows()).isEqualTo(70_000);
                    assertThat(detail.getMaxInputBytes()).isEqualTo(80L << 20);
                });
        assertThatThrownBy(() -> compiler.compile(QUERY + " RESOURCE_BUDGET (0, 1)"))
                .hasMessageContaining("resource budget");
        assertThatThrownBy(() -> compiler.compile(QUERY + " RESOURCE_BUDGET (9223372036854775808, 1)"))
                .hasMessageContaining("BIGINT");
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
