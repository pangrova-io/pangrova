package org.pangrova.server.coordinator.governance;

import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.lineage.QueryLineageFact;

import java.util.HashMap;
import java.util.Map;

/** Converts the completed read's actual split identities to selectors, never to authorization grants. */
final class QualityReadSnapshots {
    private QualityReadSnapshots() {}

    static Map<String, SourceSnapshot> observed(String queryId, QualityReadRequest request,
            QueryLineageFact fact) {
        if (!queryId.equals(fact.queryId()) || fact.phase() != LineageEventType.COMPLETE) {
            throw new GovernanceQueryException("", "Quality source evidence belongs to a different execution");
        }
        String target = String.join(".", request.catalog(), request.schema(), request.table());
        var sources = new HashMap<String, SourceSnapshot>();
        for (var input : fact.lineage().inputs()) {
            var snapshot = input.sourceSnapshot();
            if (snapshot == null || snapshot.connectorId() == null) {
                throw new GovernanceQueryException("", "Quality source has no dispatched revision");
            }
            String key = target.equals(input.name()) ? targetKey(request) : referenceKey(input.name());
            var previous = sources.putIfAbsent(key, snapshot);
            if (previous != null && !previous.equals(snapshot)) {
                throw new GovernanceQueryException("", "Conflicting quality source revisions");
            }
        }
        if (!sources.containsKey(targetKey(request))) {
            throw new GovernanceQueryException("", "Quality read did not observe the authorized target");
        }
        return Map.copyOf(sources);
    }

    static Map<String, Long> selectors(QualityReadRequest request) {
        if (request.type() == QualityQueryType.COUNTS) return Map.of();
        if (!request.sources().containsKey(targetKey(request))) {
            throw new GovernanceQueryException("", "Quality samples require the counted target revision");
        }
        var selectors = new HashMap<String, Long>();
        request.sources().forEach((key, source) -> {
            long revision;
            try {
                revision = Long.parseLong(source.identity());
            } catch (NumberFormatException invalid) {
                throw new GovernanceQueryException("", "Quality source has no numeric snapshot selector", invalid);
            }
            if (revision <= 0 || !Long.toString(revision).equals(source.identity()) || source.connectorId() == null) {
                throw new GovernanceQueryException("", "Invalid quality source revision");
            }
            selectors.put(key, revision);
        });
        return Map.copyOf(selectors);
    }

    private static String targetKey(QualityReadRequest request) {
        return PlanningSnapshotSelectors.tableKey(request.catalog(), request.schema(), request.table());
    }

    private static String referenceKey(String qualified) {
        String[] components = qualified.split("\\.", -1);
        if (components.length != 3) {
            throw new GovernanceQueryException("", "Ambiguous quality source name");
        }
        return PlanningSnapshotSelectors.tableKey(components[0], components[1], components[2]);
    }
}
