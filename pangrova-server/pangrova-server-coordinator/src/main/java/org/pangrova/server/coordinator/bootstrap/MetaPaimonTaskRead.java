package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission.Paimon;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission.PaimonAppend;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission.PaimonFixed;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;

import java.util.List;
import java.util.Optional;

/** Invoked only after the original task has been reopened for its authenticated assigned Worker. */
record MetaPaimonTaskRead(NativeWriteCommitTracker writes) implements PaimonTaskReadAccess {
    private Optional<MetaPaimonParent> selected(PaimonAppend admission) {
        var id = admission.original().executionId();
        return MetaPaimonInsert.accepted(writes, id, writes.peekWriteState(id)).requireCurrent()
                .verifiedParent(admission);
    }

    private MetaPaimonParent parent(PaimonAppend admission) {
        return selected(admission).orElseThrow(() -> new SecurityException("No Paimon publication for this task"));
    }

    @Override public void requireOriginal(Paimon admission) { selected(admission); }
    @Override public void requireOriginal(PaimonFixed admission) { selected(admission); }
    @Override public PaimonAcceptedRequest taskParent(Paimon admission) { return parent(admission).accepted(); }
    @Override public PaimonAcceptedRequest taskParent(PaimonFixed admission) { return parent(admission).accepted(); }

    @Override public List<Receipt> taskMembers(Paimon admission, long start, int limit) {
        return parent(admission).page(start, limit);
    }

    @Override public List<Receipt> taskMembers(PaimonFixed admission, long start, int limit) {
        return parent(admission).page(start, limit);
    }
}
