package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract;
import org.pangrova.protocol.v2.TaskRequest;

/** The Worker rechecks each physical read against the exact original Meta selection. */
public sealed interface OrdinaryLanceOriginal {
    Runnable requireCurrent();

    /** Whole-table S3 reads receive only the selected manifest and DATA members. */
    record Table(LanceReadBinding binding, Runnable requireCurrent) implements OrdinaryLanceOriginal {
        public Table {
            if (binding == null || requireCurrent == null
                    || !binding.approval().startsWith(OrdinaryLanceScalarTaskContract.MARKER)
                    || binding.projection().stream().anyMatch(name -> name.startsWith("$"))) {
                throw new SecurityException("Different ordinary Lance read role or projection");
            }
        }
    }

    /** The OSS task already carries the exact manifest, DATA and INDEX receipts. */
    record Btree(TaskRequest issued, ByteString approval,
            Runnable requireCurrent) implements OrdinaryLanceOriginal {
        public Btree {
            if (issued == null || requireCurrent == null || approval == null
                    || !approval.startsWith(OrdinaryLanceScalarTaskContract.MARKER)
                    || !OrdinaryLanceScalarTaskContract.ossBtree(issued)) {
                throw new SecurityException("Missing original OSS B-tree task evidence");
            }
            OrdinaryLanceScalarTaskContract.require(issued, approval);
        }

        public void requireIssued(TaskRequest actual, ByteString signed) {
            if (!issued.equals(actual) || !approval.equals(signed)) {
                throw new SecurityException("Changed OSS B-tree admission or task");
            }
        }
    }
}
