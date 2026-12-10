package org.pangrova.connector.paimon;

/** Private format plan identity. Only the complete-group algorithm is selected by production factories. */
enum PaimonCompactionPlanAlgorithm {
    COMPLETE_GROUP("pangrova-paimon-compaction-plan-v2"),
    FIXED_SEQUENCE("pangrova-paimon-compaction-plan-v3-fixed-sequence");

    private final String domain;

    PaimonCompactionPlanAlgorithm(String domain) {
        this.domain = domain;
    }

    String domain() {
        return domain;
    }
}
