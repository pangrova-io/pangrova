package org.pangrova.coordinator.query.task;

import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.function.Supplier;

/** Retain an opaque publication capability only for this intent and this catalog call. */
public interface ManagedWriteQualityGate {
    /** A confirmed, durably measured ERROR rule rejected the write. Carries no private rule data. */
    final class Rejected extends RuntimeException {
        public Rejected() {
            super("Write blocked by quality rules");
        }
    }

    /** A child import proves its durable parent and never assumes a foreground SQL session. */
    interface Stage {
        Publication authorizeStage(ExecutionAnchor anchor, WriteCommitEntry intent, SchemaTableName table,
                org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.StageApproval child);
    }

    /** A scheduled private refresh proves its original maintenance occurrence, never a fake SQL session. */
    interface Materialization {
        Publication authorizeScheduledMaterialization(ExecutionAnchor anchor,
                org.pangrova.query.api.session.StatementAuthorityBinding statement, WriteCommitEntry intent,
                SchemaTableName table, Supplier<List<TypedRow>> input,
                org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval approval,
                Supplier<ExecutionAnchor> currentGrant);
    }

    /** A retained FILE is bound to its own authenticated query and exact Blob target. */
    interface RetainedFile {
        Publication authorizeFile(ExecutionAnchor anchor,
                org.pangrova.query.api.session.QuerySession.RetainedFileAuthority statement,
                WriteCommitEntry intent, SchemaTableName table, Supplier<List<TypedRow>> input,
                org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval approval,
                Supplier<ExecutionAnchor> currentGrant);
    }

    boolean managed(CatalogDescriptor descriptor);

    Publication authorize(ExecutionAnchor anchor, SqlSessionAdmission session, WriteCommitEntry intent,
            SchemaTableName table, Supplier<List<TypedRow>> input,
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval approval,
            Supplier<ExecutionAnchor> currentGrant);
}
