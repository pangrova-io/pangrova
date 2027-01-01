package org.pangrova.coordinator.query.task;

import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

/** Durable write-ahead transfer. A successful catalog CAS atomically commits this exact intent. */
@FunctionalInterface
public interface ManagedWriteJournal {
    /** Return a single-proposal capability only after the complete original is under custody. */
    Prepared recordIntent(WriteCommitEntry entry, Publication authorization);

    /** Installed once, before any report is accepted. Both components own the same managed write. */
    record CommitAuthority(ManagedWriteQualityGate gate, ManagedWriteJournal journal) {
        public CommitAuthority {
            java.util.Objects.requireNonNull(gate, "gate");
            java.util.Objects.requireNonNull(journal, "journal");
        }
    }

    /** A format owner must use the original Worker evidence and the recorded proposal. */
    interface Original extends Prepared {
        org.pangrova.connector.api.write.CommittedWrite commitOriginal(
                org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval approval,
                WriteCommitEntry entry);
    }

    /** The storage owner confirms the original receipt, never a separately observed table head. */
    interface Prepared extends Publication {
        void requireCommitted();
    }
}
