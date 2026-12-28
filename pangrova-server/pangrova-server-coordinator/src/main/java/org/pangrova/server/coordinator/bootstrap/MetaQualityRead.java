package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner;

import java.util.Optional;
import java.util.function.Function;

/** A quality child borrows one admitted parent's subject, acceptance and rule for one physical read. */
record MetaQualityRead(CoordinatorQualityQueryRunner.ManualSelection selection, IcebergInputReader.Child child) {
    static Optional<CoordinatorQualityQueryRunner.ManualSelection> current(
            QueryStateMachine state, Function<String, QueryStateMachine> states) {
        return state.manualQualityRead().map(plan -> CoordinatorQualityQueryRunner.requireManualRead(
                state, states.apply(plan.parent().executionId())));
    }

    static MetaQualityRead select(CoordinatorQualityQueryRunner.ManualSelection plan, SelectedTableRead read,
            CoordinatorMetaCatalogAuthority.Access access) {
        var request = plan.request();
        if (!request.tableId().toString().equals(read.identity().formatTableUuid())
                || !request.catalog().equals(read.name().catalog()) || !request.schema().equals(read.name().schema())
                || !request.table().equals(read.name().table())) {
            throw new SecurityException("Quality stage selected a different table");
        }
        var parent = MetaQueryOwner.from(access.runtime()).requireOwner(
                plan.parent(), plan.parent().executionId(), access.deadline());
        return new MetaQualityRead(plan, new IcebergInputReader.Child(parent, plan.acceptanceSha256(),
                plan.child().executionId(), plan.child().fencingToken(), request.ruleId(), plan.ruleRevision(),
                plan.writeCommitFingerprint()));
    }

    int purpose() {
        return switch (selection.request().type()) {
            case COUNTS -> 1;
            case SAMPLES -> 2;
        };
    }

    String expressionSha256() {
        return Sha256Digests.sha256Hex(selection.request().expression());
    }
}
