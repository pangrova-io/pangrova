package org.pangrova.testing.integration.catalog;

import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.v2.TaskRequest;

/** Exposes the existing fixture's exact admitted bytes to the shared transport assertions. */
final class CompactionFixtureOriginals {
    private CompactionFixtureOriginals() {}

    static IssuedCompactionStages.Source issued(CompactionWorkerTaskAuthority fixture) {
        return ref -> {
            var row = fixture.original(ref.run(), ref.page(), ref.group(), ref.attempt()).orElseThrow();
            if (row.drained() || !row.bound()) throw new IllegalStateException("Stage is not active");
            var bytes = fixture.originalRequest(ref.run(), ref.page(), ref.group(), ref.attempt()).orElseThrow();
            return new IssuedCompactionStages.Dispatched(row.issuance().orElseThrow(), TaskRequest.parseFrom(bytes.bytes()));
        };
    }
}
