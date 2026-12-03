package org.pangrova.materialization.kernel.domain;

import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;

class AttemptCommandIntentTest {

    @Test
    void digestIsStableAcrossMapAndSetOrderButNotMeaning() {
        var object = MaterializationTestFixtures.objectId("intent");
        var requester = new Principal("user:alice");
        var groups = new LinkedHashSet<>(Set.of("group-one", "group-two"));
        var properties = new LinkedHashMap<String, String>();
        properties.put("option-a", "值");
        properties.put("option-b", "val:ue");
        var first = definition("SELECT '称' FROM orders", groups, properties);
        var reversed = new LinkedHashMap<String, String>();
        reversed.put("option-b", "val:ue");
        reversed.put("option-a", "值");
        var second = definition("SELECT '称' FROM orders", Set.of("group-two", "group-one"), reversed);
        assertThat(first.fingerprint(object, requester)).isEqualTo(second.fingerprint(object, requester));
        assertThat(first.fingerprint(object, requester))
                .isNotEqualTo(definition("SELECT ' 称' FROM orders", groups, properties).fingerprint(object, requester))
                .isNotEqualTo(first.fingerprint(object, new Principal("user:bob")));
        groups.clear();
        properties.clear();
        assertThat(first.fingerprint(object, requester)).isEqualTo(second.fingerprint(object, requester));
    }

    @Test
    void scheduledIntentUsesDueNotLeaseAndDistinguishesWindows() {
        var object = MaterializationTestFixtures.objectId("intent");
        var requester = new Principal("user:alice");
        var due = Instant.parse("2026-01-01T00:00:00Z");
        var first = new AttemptCommandIntent.Refresh(TriggerKind.SCHEDULED, Optional.of(due));
        var second = new AttemptCommandIntent.Refresh(TriggerKind.SCHEDULED, Optional.of(due.plusSeconds(1)));
        assertThat(first.fingerprint(object, requester)).isNotEqualTo(second.fingerprint(object, requester));
        assertThat(first.fingerprint(object, requester)).isNotEqualTo(
                new AttemptCommandIntent.Refresh(TriggerKind.MANUAL, Optional.empty()).fingerprint(object, requester));
    }

    private static AttemptCommandIntent.Definition definition(String sql, Set<String> groups,
            Map<String, String> props) {
        return new AttemptCommandIntent.Definition(MaterializationDefinitionOperation.CREATE,
                MaterializationKind.DYNAMIC_TABLE, sql, MaterializationTestFixtures.DEFINER, groups,
                SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(),
                Optional.of(new TargetLag(Duration.ofMinutes(5))), props, false);
    }
}
