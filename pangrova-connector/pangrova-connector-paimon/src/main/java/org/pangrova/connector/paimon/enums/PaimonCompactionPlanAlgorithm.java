package org.pangrova.connector.paimon.enums;

import org.pangrova.common.api.annotation.Internal;

/** Private format plan identity. Only the complete-group algorithm is selected by production factories. */
@Internal
public enum PaimonCompactionPlanAlgorithm {
    COMPLETE_GROUP("pangrova-paimon-compaction-plan-v2"),
    FIXED_SEQUENCE("pangrova-paimon-compaction-plan-v3-fixed-sequence");

    private final String domain;

    PaimonCompactionPlanAlgorithm(String domain) {
        this.domain = domain;
    }

    public String domain() {
        return domain;
    }
}
