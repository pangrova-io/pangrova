package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.OwnedFact;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.Scope;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;

/** Reduce an unordered audit traversal to the caller's newest matching facts in bounded space. */
final class MetaDatasetLineage {
    private static final Comparator<OwnedFact> ORDER = Comparator
            .comparingLong((OwnedFact row) -> row.fact().timestampMs())
            .thenComparing(row -> row.fact().eventId().toString());

    private final Scope caller;
    private final String dataset;
    private final int limit;
    private final boolean source;
    private final PriorityQueue<OwnedFact> matches = new PriorityQueue<>(ORDER);

    MetaDatasetLineage(Scope caller, String dataset, int limit, boolean source) {
        if (dataset == null || dataset.isBlank() || dataset.indexOf(0) >= 0 || limit < 1 || limit > 100) {
            throw new IllegalArgumentException("Lineage requires a dataset and a limit from 1 to 100");
        }
        this.caller = Objects.requireNonNull(caller);
        this.dataset = dataset;
        this.limit = limit;
        this.source = source;
    }

    void requireAccess(org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess access) {
        access.requireCurrent();
        if (access.tenant().isEmpty() || !access.permits(caller.principal(), caller.tenantId())) {
            throw new SecurityException("Lineage caller differs from active tenant membership");
        }
    }

    void add(OwnedFact row) {
        if (!caller.equals(row.owner()) || row.fact().phase() == LineageEventType.START) return;
        var lineage = row.fact().lineage();
        if ((source ? lineage.inputs() : lineage.outputs()).stream()
                .noneMatch(member -> dataset.equals(member.name()))) return;
        matches.add(row);
        if (matches.size() > limit) matches.remove();
    }

    List<OwnedFact> results() {
        return matches.stream().sorted(ORDER.reversed()).toList();
    }
}
