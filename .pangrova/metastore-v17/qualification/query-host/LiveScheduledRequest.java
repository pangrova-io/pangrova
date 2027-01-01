package org.pangrova.server.coordinator.governance;

import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;

import java.util.Map;
import java.util.UUID;

/** Exercise real SQL rendering and fingerprinting for an admission-only fixture. No table read is executed. */
public final class LiveScheduledRequest {
    private LiveScheduledRequest() {}

    public static String fingerprint(ScheduledQualityTerm term, QuerySession session) {
        var request = new QualityReadRequest(1, "lake", "sales", "orders",
                UUID.fromString("8c46fdbc-a33d-4d27-913f-441f78af5497"), "id > 0", QualityQueryType.COUNTS, Map.of());
        return ScheduledQualityFingerprint.of(term, request, QualityReadSql.render(request), session);
    }
}
