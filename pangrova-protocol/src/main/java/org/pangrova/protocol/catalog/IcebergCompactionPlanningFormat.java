package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.enums.IcebergCompactionGroupKind;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Explicit installed format role for the original admitted Iceberg metadata source only. */
@Internal
public interface IcebergCompactionPlanningFormat
        extends RecordedCompactionPlanningFactory<IcebergCompactionPlanningFormat.PlanningInput> {
    /** Read allowance from the original qualified coordinator, never an SDK-selected larger window. */
    record PlanningInput(IcebergCompactionAdmission.PlanningSource source, int windowBytes, int readStreams,
            boolean deleteAware) {
        public PlanningInput(IcebergCompactionAdmission.PlanningSource source, int windowBytes, int readStreams) {
            this(source, windowBytes, readStreams, false);
        }

        public PlanningInput {
            Objects.requireNonNull(source);
            if (windowBytes <= 0 || readStreams <= 0 || (long) windowBytes * readStreams
                    > source.request().budget().maxWorkingSetBytesPerGroup()) {
                throw new IllegalArgumentException("Iceberg planning ranges exceed the original admitted budget");
            }
        }
    }

    /** Immutable metadata only. No stage session, object grant, callbacks or caller-selected paths cross this role. */
    record StageHeader(IcebergCompactionAdmission.RecordedReference original, SourceCatalogDeclaration declaration,
            CompactionStageRequest request, CatalogObjectMembership.Receipt metadata) {
        public StageHeader {
            Objects.requireNonNull(original);
            Objects.requireNonNull(metadata);
            request.requireDeployment(declaration);
            var admission = original.admission();
            var parent = admission.parent();
            if (!parent.metadataUri().equals(metadata.uri())
                    || !parent.plan().scope().namespaceId().equals(metadata.namespaceId())
                    || !parent.plan().deployment().equals(declaration.deployment())
                    || !parent.plan().tenant().equals(request.key().tenant())
                    || !admission.principal().equals(request.principal())
                    || !admission.run().equals(request.attempt().plan().run())) {
                throw new IllegalArgumentException("Original Iceberg group requires its accepted parent and task");
            }
        }

        public static StageHeader of(IcebergCompactionAdmission.StageSource source) {
            return new StageHeader(source.original(), source.declaration(), source.request(), source.metadata());
        }
    }

    /** The installed format, not generic scheduling code, interprets the immutable group descriptor. */
    IcebergCompactionGroupKind groupKind(CompactionPlan.Group group);

    /** Independently recover the admitted group's exact SDK inputs on the trusted metadata host. */
    default List<CatalogObjectMembership.Required> originalStageInputs(StageHeader original,
            Map<String, String> resolved,
            int windowBytes, int readStreams, Runnable requireOwned) {
        return originalStageInputs(original, resolved, windowBytes, readStreams, false, requireOwned);
    }

    List<CatalogObjectMembership.Required> originalStageInputs(StageHeader original, Map<String, String> resolved,
            int windowBytes, int readStreams, boolean deleteAware, Runnable requireOwned);
}
